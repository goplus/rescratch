package postgres

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"time"

	"github.com/goplus/rescratch/internal/archive"
	"github.com/lib/pq"
)

// Repository supplies a snapshot of repository data in the Catalog caller's transaction.
// Opening the physical contents of an attachment happens before starting a write transaction.
type Repository interface {
	UploadAvatar(context.Context, string, []byte) (int64, error)
	HeadInTx(context.Context, *sql.Tx, string, bool) (*string, error)
	FilesInTx(context.Context, *sql.Tx, string, string) ([]archive.File, error)
	ApplyInTx(context.Context, *sql.Tx, string, archive.Decision, archive.Trees) (archive.Commit, error)
	VerifiedObjectID(context.Context, *sql.Tx, string, string, int64, string) (int64, error)
	VerifiedObjectsByID(context.Context, *sql.Tx, string, []int64) (map[int64]archive.Object, error)
	OpenObject(context.Context, string, string) (io.ReadCloser, int64, error)
}

type metricsCursor struct {
	ObservedAt    time.Time `json:"observedAt"`
	ObservationID int64     `json:"observationId"`
	SeenProjects  []int64   `json:"seenProjects,omitempty"`
}

func encodeMetricsCursor(c metricsCursor) (string, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func decodeMetricsCursor(raw string) (metricsCursor, error) {
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return metricsCursor{}, archive.ErrInvalidArgument
	}
	var c metricsCursor
	if json.Unmarshal(b, &c) != nil || c.ObservationID < 1 || c.ObservedAt.IsZero() {
		return metricsCursor{}, archive.ErrInvalidArgument
	}
	return c, nil
}

func (s *Service) ReadMetrics(ctx context.Context, in archive.MetricsBatchReadRequest) (archive.MetricsBatchReadResponse, error) {
	if s.db == nil || len(in.ProjectIDs) == 0 || len(in.ProjectIDs) > 100 || in.Limit < 1 || in.Limit > 500 || !in.From.Before(in.To) || in.To.Sub(in.From) > 90*24*time.Hour {
		return archive.MetricsBatchReadResponse{}, archive.ErrInvalidArgument
	}
	seen := make(map[int64]bool, len(in.ProjectIDs))
	for _, id := range in.ProjectIDs {
		if id < 1 || seen[id] {
			return archive.MetricsBatchReadResponse{}, archive.ErrInvalidArgument
		}
		seen[id] = true
	}
	if len(in.Fields) != 3 || in.Fields[0] != "views" || in.Fields[1] != "loves" || in.Fields[2] != "favorites" {
		return archive.MetricsBatchReadResponse{}, archive.ErrInvalidArgument
	}
	var cursor *metricsCursor
	if in.Cursor != nil {
		c, err := decodeMetricsCursor(*in.Cursor)
		if err != nil {
			return archive.MetricsBatchReadResponse{}, err
		}
		cursor = &c
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT o.project_id,o.observation_id,o.observed_at,
 (o.metrics->>'views')::bigint,(o.metrics->>'loves')::bigint,(o.metrics->>'favorites')::bigint
FROM mirror.observations o
JOIN mirror.projects p ON p.project_id=o.project_id
WHERE o.project_id = ANY($1) AND p.status <> 'gone' AND o.metrics IS NOT NULL
 AND o.observed_at >= $2 AND o.observed_at < $3
 AND ($4::timestamptz IS NULL OR (o.observed_at,o.observation_id)>($4,$5))
ORDER BY o.observed_at,o.observation_id LIMIT $6`, pqInt64Array(in.ProjectIDs), in.From.UTC(), in.To.UTC(), valueTime(cursor), valueID(cursor), in.Limit+1)
	if err != nil {
		return archive.MetricsBatchReadResponse{}, err
	}
	defer rows.Close()
	items := make(map[int64]*archive.MetricsBatchReadItem, len(in.ProjectIDs))
	seenProjects := make(map[int64]bool, len(in.ProjectIDs))
	var last metricsCursor
	count := 0
	hasMore := false
	for rows.Next() {
		var id int64
		var sample archive.MetricsBatchReadSample
		if err := rows.Scan(&id, &sample.ObservationID, &sample.ObservedAt, &sample.Views, &sample.Loves, &sample.Favorites); err != nil {
			return archive.MetricsBatchReadResponse{}, err
		}
		if count == in.Limit {
			hasMore = true
			continue
		}
		last = metricsCursor{ObservedAt: sample.ObservedAt, ObservationID: sample.ObservationID}
		seenProjects[id] = true
		item := items[id]
		if item == nil {
			item = &archive.MetricsBatchReadItem{ProjectID: id, Status: "ok", Samples: []archive.MetricsBatchReadSample{}}
			items[id] = item
		}
		item.Samples = append(item.Samples, sample)
		count++
	}
	if err := rows.Err(); err != nil {
		return archive.MetricsBatchReadResponse{}, err
	}
	if err := rows.Close(); err != nil {
		return archive.MetricsBatchReadResponse{}, err
	}
	projectStatus := make(map[int64]string, len(in.ProjectIDs))
	statusRows, err := s.db.QueryContext(ctx, `SELECT project_id,status FROM mirror.projects WHERE project_id=ANY($1)`, pqInt64Array(in.ProjectIDs))
	if err != nil {
		return archive.MetricsBatchReadResponse{}, err
	}
	for statusRows.Next() {
		var id int64
		var status string
		if err := statusRows.Scan(&id, &status); err != nil {
			statusRows.Close()
			return archive.MetricsBatchReadResponse{}, err
		}
		projectStatus[id] = status
	}
	if err := statusRows.Err(); err != nil {
		statusRows.Close()
		return archive.MetricsBatchReadResponse{}, err
	}
	if err := statusRows.Close(); err != nil {
		return archive.MetricsBatchReadResponse{}, err
	}
	out := make([]archive.MetricsBatchReadItem, 0, len(items))
	for _, id := range in.ProjectIDs {
		if item, ok := items[id]; ok {
			out = append(out, *item)
		}
	}
	if !hasMore {
		for _, id := range in.ProjectIDs {
			if cursor != nil && slices.Contains(cursor.SeenProjects, id) {
				continue
			}
			if _, ok := items[id]; ok {
				continue
			}
			status := "no_samples"
			if projectStatus[id] == "" || projectStatus[id] == "gone" {
				status = "unavailable"
			}
			out = append(out, archive.MetricsBatchReadItem{ProjectID: id, Status: status, Samples: []archive.MetricsBatchReadSample{}})
		}
	}
	var next *string
	if hasMore {
		last.SeenProjects = make([]int64, 0, len(seenProjects))
		for _, id := range in.ProjectIDs {
			if seenProjects[id] || (cursor != nil && slices.Contains(cursor.SeenProjects, id)) {
				last.SeenProjects = append(last.SeenProjects, id)
			}
		}
		token, err := encodeMetricsCursor(last)
		if err != nil {
			return archive.MetricsBatchReadResponse{}, err
		}
		next = &token
	}
	return archive.MetricsBatchReadResponse{Items: out, NextCursor: next}, nil
}

func valueTime(c *metricsCursor) any {
	if c == nil {
		return nil
	}
	return c.ObservedAt
}
func valueID(c *metricsCursor) any {
	if c == nil {
		return nil
	}
	return c.ObservationID
}
func pqInt64Array(ids []int64) interface{} { return pq.Array(ids) }

type Service struct {
	tx         *sql.Tx // set only on the transaction-scoped publication adapter
	db         *sql.DB
	repository Repository
}

func NewCatalog(db *sql.DB, repository Repository) *Service {
	return &Service{db: db, repository: repository}
}

func (s *Service) Receipt(ctx context.Context, publisher, key string, id int64) (archive.PublicationReceipt, error) {
	project, _, receipt, err := publicationReceipt(ctx, s.db, publisher, key)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && project != id) {
		return archive.PublicationReceipt{}, ErrPublicationNotFound
	}
	return receipt, err
}
