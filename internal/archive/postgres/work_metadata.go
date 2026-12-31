package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
)

// NewWorkCatalog retains observation receipts and Discovery's metrics during cutover.
// Only the private Archive service has access to the metadata bucket.
func NewWorkCatalog(db *sql.DB, objects *Objects) *Service {
	s := &Service{db: db, objects: objects}
	if objects != nil {
		s.metadata = objects.backend
	}
	return s
}

type metadataRef struct {
	Key    string `json:"key"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

func workMetadata(p archive.ProjectPublication) api.WorkMetadata {
	return api.WorkMetadata{Metadata: api.Metadata(*p.Metadata), Stats: api.Metrics(*p.Metrics), ObservedAt: p.ObservedAt}
}

func (s *Service) storeMetadata(ctx context.Context, id int64, p archive.ProjectPublication) (metadataRef, error) {
	data, err := json.Marshal(workMetadata(p))
	if err != nil || len(data) > 16<<20 {
		return metadataRef{}, ErrInvalidArgument
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(data))
	key := fmt.Sprintf("projects/%d/metadata/%s-%s.json", id, p.ObservedAt.UTC().Format("20060102T150405.000000Z"), hash)
	file, remove, err := s.metadata.Stage()
	if err != nil {
		return metadataRef{}, ErrUnavailable
	}
	defer remove()
	_, err = file.Write(data)
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		return metadataRef{}, ErrUnavailable
	}
	if err = s.metadata.Put(ctx, key, file.Name()); err != nil {
		return metadataRef{}, ErrUnavailable
	}
	return metadataRef{key, int64(len(data)), hash}, nil
}

// Read only the pointer committed with the observation. A failed upload or an
// uncommitted concurrent write must never become the current metadata.
func (s *Service) LatestMetadata(ctx context.Context, id int64) (api.WorkMetadata, error) {
	var out api.WorkMetadata
	var raw []byte
	err := s.db.QueryRowContext(ctx, `SELECT o.attributes->'snapshot' FROM mirror.observations o
 JOIN mirror.projects p USING(project_id)
 WHERE o.project_id=$1 AND p.status='active' AND o.result='metadata'
 ORDER BY o.observed_at DESC,o.observation_id DESC LIMIT 1`, id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) || err == nil && len(raw) == 0 {
		return out, archive.ErrObjectAbsent
	}
	if err != nil {
		return out, err
	}
	return s.readSnapshot(ctx, id, raw)
}

func (s *Service) readSnapshot(ctx context.Context, id int64, raw []byte) (api.WorkMetadata, error) {
	var out api.WorkMetadata
	var ref metadataRef
	if json.Unmarshal(raw, &ref) != nil || ref.Size < 1 || ref.Size > 16<<20 {
		return out, ErrUnavailable
	}
	body, err := s.metadata.Open(ctx, ref.Key, ref.Size)
	if err != nil {
		return out, ErrUnavailable
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, ref.Size+1))
	if err != nil || int64(len(data)) != ref.Size || fmt.Sprintf("%x", sha256.Sum256(data)) != ref.SHA256 || json.Unmarshal(data, &out) != nil || out.ID != id || out.Public == nil || !*out.Public {
		return api.WorkMetadata{}, ErrUnavailable
	}
	return out, nil
}

// Keep just the observation reference, avatar backfill hint and public counters
// used by Discovery. Do not materialize attribute/metric timelines.
func workObservation(ref metadataRef, p archive.ProjectPublication) (json.RawMessage, json.RawMessage, error) {
	a, m := p.Metadata.Author, p.Metrics
	attributes, err := json.Marshal(map[string]any{"snapshot": ref, "author": map[string]any{"id": a.ID, "avatarAvailable": a.AvatarAvailable}})
	if err != nil {
		return nil, nil, err
	}
	metrics, err := json.Marshal(map[string]*int64{"views": m.Views, "loves": m.Loves, "favorites": m.Favorites})
	return attributes, metrics, err
}

type projectState struct {
	status      string
	first, last time.Time
}

func writeProjectState(ctx context.Context, tx *sql.Tx, id int64, state projectState) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO archive.projects AS p(project_id,status,first_seen_at,last_observed_at)
 VALUES($1,$2,$3,$4) ON CONFLICT(project_id) DO UPDATE SET
 status=excluded.status,first_seen_at=excluded.first_seen_at,last_observed_at=excluded.last_observed_at
 WHERE (p.status,p.first_seen_at,p.last_observed_at) IS DISTINCT FROM
 (excluded.status,excluded.first_seen_at,excluded.last_observed_at)`, id, state.status, state.first, state.last)
	return err
}

func writeProjectMetadata(ctx context.Context, tx *sql.Tx, m api.WorkMetadata, state projectState) error {
	var parent, root *int64
	if m.Remix != nil {
		parent, root = m.Remix.Parent, m.Remix.Root
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO archive.projects AS p
 (project_id,title,author,author_id,description,instructions,remix_parent_id,remix_root_id,created_at,shared_at,status,first_seen_at,last_observed_at,views,loves,favorites,remixes,metrics_observed_at)
 VALUES ($1,coalesce($2,''),coalesce($3,''),$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
 ON CONFLICT(project_id) DO UPDATE SET
 status=excluded.status,first_seen_at=excluded.first_seen_at,last_observed_at=excluded.last_observed_at,
 views=excluded.views,loves=excluded.loves,favorites=excluded.favorites,remixes=excluded.remixes,
 metrics_observed_at=excluded.metrics_observed_at,
 title=excluded.title,author=excluded.author,author_id=excluded.author_id,
 description=excluded.description,instructions=excluded.instructions,
 remix_parent_id=excluded.remix_parent_id,remix_root_id=excluded.remix_root_id,
 created_at=excluded.created_at,shared_at=excluded.shared_at,revision=p.revision+CASE WHEN (p.title,p.author,p.author_id,p.description,p.instructions,p.remix_parent_id,p.remix_root_id,p.created_at,p.shared_at)
 IS DISTINCT FROM (excluded.title,excluded.author,excluded.author_id,excluded.description,excluded.instructions,
 excluded.remix_parent_id,excluded.remix_root_id,excluded.created_at,excluded.shared_at) THEN 1 ELSE 0 END`,
		m.ID, m.Title, m.Author.Username, m.Author.ID, m.Description, m.Instructions, parent, root, m.History.Created, m.History.Shared, state.status, state.first, state.last,
		m.Stats.Views, m.Stats.Loves, m.Stats.Favorites, m.Stats.Remixes, m.ObservedAt)
	return err
}
