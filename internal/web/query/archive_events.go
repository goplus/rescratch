package query

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"

	api "github.com/goplus/rescratch/api/web"
	"github.com/lib/pq"
)

type ArchivePosition struct {
	PublishedAt time.Time
	ProjectID   int64
	VersionID   string
}

type ArchiveEventFilter struct {
	Kind   string
	From   *time.Time
	To     time.Time
	Before *ArchivePosition
	Limit  int
}

type ArchiveEventRow struct {
	api.AdminArchiveEvent
}

const archiveEventSQL = `
SELECT p.project_id,encode(p.version,'hex'),p.archived_at
FROM archive.project_versions p
WHERE ($1::timestamptz IS NULL OR p.archived_at >= $1)
  AND p.archived_at < $2
  AND ($3::timestamptz IS NULL OR (p.archived_at,p.project_id,p.version) < ($3,$4::bigint,decode($5,'hex')))
  AND ($6 = 'new_version') = EXISTS (
    SELECT 1 FROM archive.project_versions earlier
    WHERE earlier.project_id = p.project_id
      AND (earlier.archived_at,earlier.version) < (p.archived_at,p.version)
  )
ORDER BY p.archived_at DESC,p.project_id DESC,p.version DESC
LIMIT $7`

func (s *Reader) CheckArchiveEvents(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `SELECT project_id, version, archived_at FROM archive.project_versions WHERE false`)
	if err != nil {
		return err
	}
	return rows.Close()
}

func (s *Reader) ListArchiveEvents(ctx context.Context, filter ArchiveEventFilter) ([]ArchiveEventRow, error) {
	var before *time.Time
	var projectID int64
	var version string
	if filter.Before != nil {
		before = &filter.Before.PublishedAt
		projectID, version = filter.Before.ProjectID, filter.Before.VersionID
	}
	rows, err := s.db.QueryContext(ctx, archiveEventSQL, filter.From, filter.To, before, projectID, version, filter.Kind, filter.Limit)
	if err != nil {
		return nil, archiveEventReadError(ctx, err)
	}
	defer rows.Close()
	items := make([]ArchiveEventRow, 0, filter.Limit)
	for rows.Next() {
		item := ArchiveEventRow{}
		if err := rows.Scan(&item.ProjectID, &item.VersionID, &item.PublishedAt); err != nil {
			return nil, err
		}
		item.CollectionStatus = "archived"
		item.Kind = filter.Kind
		item.PublishedAt = item.PublishedAt.UTC()
		items = append(items, item)
	}
	return items, archiveEventReadError(ctx, rows.Err())
}

func archiveEventReadError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, driver.ErrBadConn) {
		return fmt.Errorf("%w: %w", ErrStorageUnavailable, err)
	}
	var pg *pq.Error
	if errors.As(err, &pg) {
		switch pg.Code {
		case "42501", "57P01", "57P02", "57P03":
			return fmt.Errorf("%w: %w", ErrStorageUnavailable, err)
		}
		if pg.Code.Class() == "08" {
			return fmt.Errorf("%w: %w", ErrStorageUnavailable, err)
		}
	}
	return err
}
