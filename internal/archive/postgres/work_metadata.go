package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"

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

func (s *Service) storeMetadata(ctx context.Context, id int64, p archive.ProjectPublication) (metadataRef, error) {
	data, err := json.Marshal(api.WorkMetadata{Metadata: api.Metadata(*p.Metadata), Stats: api.Metrics(*p.Metrics), ObservedAt: p.ObservedAt})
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
// used by Web and Discovery. Do not materialize attribute/metric timelines.
func workObservation(ref metadataRef, p archive.ProjectPublication) (json.RawMessage, json.RawMessage, error) {
	a, m := p.Metadata.Author, p.Metrics
	attributes, err := json.Marshal(map[string]any{"snapshot": ref, "author": map[string]any{"id": a.ID, "avatarAvailable": a.AvatarAvailable}})
	if err != nil {
		return nil, nil, err
	}
	metrics, err := json.Marshal(m)
	return attributes, metrics, err
}

func (s *Service) indexMetadata(ctx context.Context, id int64, p archive.ProjectPublication) error {
	m := p.Metadata
	if m == nil {
		return nil
	}
	// A late sample is still available for history, but cannot roll back the index.
	res, err := s.tx.ExecContext(ctx, `UPDATE mirror.projects SET title=$3,author_user_id=$4,author_username=$5
 WHERE project_id=$1 AND last_observed_at=$2`, id, p.ObservedAt, m.Title, m.Author.ID, m.Author.Username)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil || n == 0 {
		return err
	}
	// Mirror mode does not send a separate author/portrait collection task.
	if backend, ok := s.metadata.(interface{ MirrorEnabled() bool }); ok && backend.MirrorEnabled() && m.Author.ID != nil && *m.Author.ID > 0 && m.Author.Username != nil && *m.Author.Username != "" {
		if _, err = s.tx.ExecContext(ctx, `INSERT INTO mirror.users AS u(user_id,username) VALUES($1,$2)
 ON CONFLICT(user_id) DO UPDATE SET username=excluded.username WHERE u.username IS DISTINCT FROM excluded.username`, *m.Author.ID, *m.Author.Username); err != nil {
			return err
		}
	}
	return writeProjectMetadata(ctx, s.tx, api.Metadata(*m))
}

func writeProjectMetadata(ctx context.Context, tx *sql.Tx, m api.Metadata) error {
	var parent, root *int64
	if m.Remix != nil {
		parent, root = m.Remix.Parent, m.Remix.Root
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO archive.projects AS p
 (project_id,title,author,author_id,description,instructions,remix_parent_id,remix_root_id,created_at,shared_at)
 VALUES ($1,coalesce($2,''),coalesce($3,''),$4,$5,$6,$7,$8,$9,$10)
 ON CONFLICT(project_id) DO UPDATE SET
 title=excluded.title,author=excluded.author,author_id=excluded.author_id,
 description=excluded.description,instructions=excluded.instructions,
 remix_parent_id=excluded.remix_parent_id,remix_root_id=excluded.remix_root_id,
 created_at=excluded.created_at,shared_at=excluded.shared_at,revision=p.revision+1
 WHERE (p.title,p.author,p.author_id,p.description,p.instructions,p.remix_parent_id,p.remix_root_id,p.created_at,p.shared_at)
 IS DISTINCT FROM (excluded.title,excluded.author,excluded.author_id,excluded.description,excluded.instructions,
 excluded.remix_parent_id,excluded.remix_root_id,excluded.created_at,excluded.shared_at)`,
		m.ID, m.Title, m.Author.Username, m.Author.ID, m.Description, m.Instructions, parent, root, m.History.Created, m.History.Shared)
	return err
}
