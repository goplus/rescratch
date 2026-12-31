package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	api "github.com/goplus/rescratch/api/archive"
)

type sourceInventory interface {
	Versions(context.Context, int64, string) (api.VersionPage, error)
	Download(context.Context, int64, api.WorkVersion) (api.WorkFile, error)
}

// Backfill indexes an existing 053 catalog offline. Remote reads precede the
// short per-project transaction. A dry run executes the same SQL and rolls back.
func (s *Service) Backfill(ctx context.Context, objects sourceInventory, after int64, apply bool) error {
	for {
		var id int64
		err := s.db.QueryRowContext(ctx, "SELECT project_id FROM archive.projects WHERE project_id>$1 ORDER BY project_id LIMIT 1", after).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if err = s.backfillProject(ctx, objects, id, apply); err != nil {
			return fmt.Errorf("project %d (last completed %d): %w", id, after, err)
		}
		after = id
	}
}

func (s *Service) backfillProject(ctx context.Context, objects sourceInventory, id int64, apply bool) error {
	cur, err := (Works{DB: s.db}).Get(ctx, id)
	if err != nil {
		return err
	}
	var observation int64
	var raw []byte
	err = s.db.QueryRowContext(ctx, `SELECT observation_id,attributes->'snapshot' FROM mirror.observations
 WHERE project_id=$1 AND result='metadata' ORDER BY observed_at DESC,observation_id DESC LIMIT 1`, id).Scan(&observation, &raw)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var meta api.WorkMetadata
	if observation != 0 {
		meta, err = s.readSnapshot(ctx, id, raw)
		if err != nil {
			return err
		}
	}
	versions := map[string]api.WorkVersion{}
	seen := map[string]bool{}
	for marker := ""; ; {
		if seen[marker] {
			return errors.New("repeated Kodo marker")
		}
		seen[marker] = true
		page, err := objects.Versions(ctx, id, marker)
		if err != nil {
			return err
		}
		for _, v := range page.Versions {
			if _, ok := versions[v.Version]; ok {
				return errors.New("duplicate source digest")
			}
			// Download verifies size and SHA-256 against the final key before signing.
			file, err := objects.Download(ctx, id, v)
			if err != nil {
				return err
			}
			if file.Size != v.Size || file.Format != v.Format || v.Uploaded.IsZero() {
				return errors.New("source inventory changed")
			}
			versions[v.Version] = v
		}
		marker = page.Marker
		if marker == "" {
			break
		}
	}
	if cur.Version != "" && versions[cur.Version].Format != cur.Format {
		return errors.New("current version absent or format mismatch")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var locked int64
	if err = tx.QueryRowContext(ctx, `SELECT revision FROM archive.projects WHERE project_id=$1 AND revision=$2
 AND version_count<=$3 FOR UPDATE`, id, cur.Revision, len(versions)).Scan(&locked); err != nil {
		return fmt.Errorf("concurrent change or missing history: %w", err)
	}
	var state projectState
	err = tx.QueryRowContext(ctx, `SELECT status,first_seen_at,last_observed_at FROM mirror.projects WHERE project_id=$1`, id).Scan(&state.status, &state.first, &state.last)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		_, err = tx.ExecContext(ctx, `UPDATE archive.projects SET status='active' WHERE project_id=$1 AND status IS NULL`, id)
	case err != nil:
		return err
	case observation != 0:
		err = writeProjectMetadata(ctx, tx, meta.Metadata, state)
	default:
		_, err = tx.ExecContext(ctx, `UPDATE archive.projects a SET status=p.status,first_seen_at=p.first_seen_at,
  last_observed_at=p.last_observed_at,author_id=coalesce(a.author_id,p.author_user_id)
  FROM mirror.projects p WHERE a.project_id=$1 AND p.project_id=a.project_id`, id)
	}
	if err != nil {
		return err
	}
	for _, v := range versions {
		if _, err = tx.ExecContext(ctx, `INSERT INTO archive.project_versions(project_id,version,format,archived_at)
 VALUES ($1,decode($2,'hex'),$3,$4) ON CONFLICT DO NOTHING`, id, v.Version, v.Format, v.Uploaded); err != nil {
			return err
		}
	}
	var mismatch bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mirror.project_versions m
 WHERE m.project_id=$1 AND NOT EXISTS(SELECT 1 FROM archive.project_versions a
 WHERE a.project_id=m.project_id AND a.version=decode(m.version_id,'hex')))`, id).Scan(&mismatch)
	if err != nil {
		return err
	}
	if mismatch {
		return errors.New("legacy versions require source migration")
	}
	rows, err := tx.QueryContext(ctx, "SELECT encode(version,'hex'),format FROM archive.project_versions WHERE project_id=$1", id)
	if err != nil {
		return err
	}
	defer rows.Close()
	count := len(versions)
	for rows.Next() {
		var digest, format string
		if err = rows.Scan(&digest, &format); err != nil {
			return err
		}
		if versions[digest].Format != format {
			return errors.New("indexed version differs from storage")
		}
		delete(versions, digest)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(versions) != 0 {
		return errors.New("incomplete version index")
	}
	if _, err = tx.ExecContext(ctx, `UPDATE archive.projects SET version_count=$2,recount_at=NULL
 WHERE project_id=$1 AND (version_count<>$2 OR recount_at IS NOT NULL)`, id, count); err != nil {
		return err
	}
	if !apply {
		return tx.Rollback()
	}
	return tx.Commit()
}
