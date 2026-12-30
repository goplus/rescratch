package postgres

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	api "github.com/goplus/rescratch/api/archive"
)

type versionLister interface {
	Versions(context.Context, int64, string) (api.VersionPage, error)
}

// RunVersionCounts processes one project at a time, independently of publication.
func (s Works) RunVersionCounts(ctx context.Context, objects versionLister) {
	for ctx.Err() == nil {
		job, cancel := context.WithTimeout(ctx, 2*time.Minute)
		err := s.recount(job, objects)
		cancel()
		if err == nil {
			continue
		}
		if !errors.Is(err, sql.ErrNoRows) && ctx.Err() == nil {
			slog.Warn("archive version recount", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (s Works) recount(ctx context.Context, objects versionLister) error {
	// Claim in a single statement. No database lock is held during Kodo requests.
	var id int64
	var lease time.Time
	var current string
	err := s.DB.QueryRowContext(ctx, `UPDATE archive.projects SET recount_at=now()+interval '3 minutes'
 WHERE project_id=(SELECT project_id FROM archive.projects WHERE recount_at<=now()
 ORDER BY recount_at,project_id LIMIT 1 FOR UPDATE SKIP LOCKED)
 RETURNING project_id,recount_at,encode(version,'hex')`).Scan(&id, &lease, &current)
	if err != nil {
		return err
	}
	var count int64
	found := false
	seen := map[string]bool{}
	for marker := ""; ; {
		if seen[marker] {
			return errors.New("repeated version marker")
		}
		seen[marker] = true
		page, err := objects.Versions(ctx, id, marker)
		if err != nil {
			return err
		}
		for _, v := range page.Versions {
			if v.Version == current {
				found = true
			}
		}
		count += int64(len(page.Versions))
		marker = page.Marker
		if marker == "" {
			break
		}
	}
	if !found {
		return errors.New("version list omits current source")
	}
	// Publishing a different source resets recount_at and invalidates this scan.
	_, err = s.DB.ExecContext(ctx, `UPDATE archive.projects SET version_count=$3,recount_at=NULL
 WHERE project_id=$1 AND recount_at=$2`, id, lease, count)
	return err
}
