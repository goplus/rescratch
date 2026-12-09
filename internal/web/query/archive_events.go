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
	PublishedAt   time.Time
	ObservationID int64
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
	ObservationID int64
}

const archiveEventSQL = `
WITH source_publications AS NOT MATERIALIZED (
 SELECT project_id, receipt_json->>'versionId' AS version_id, published_at,
        observation_id, receipt_json->>'collectionStatus' AS collection_status, source_run_id
 FROM mirror.catalog_publication_operations
 WHERE observation_id IS NOT NULL
   AND receipt_json->>'versionId' IS NOT NULL
   AND receipt_json->>'commitId' IS NOT NULL
)
SELECT p.project_id, p.version_id, p.published_at, p.observation_id, p.collection_status, p.source_run_id
FROM source_publications p
WHERE ($1::timestamptz IS NULL OR p.published_at >= $1)
  AND p.published_at < $2
  AND ($3::timestamptz IS NULL OR (p.published_at, p.observation_id) < ($3, $4::bigint))
  AND NOT EXISTS (
    SELECT 1 FROM source_publications earlier
    WHERE earlier.project_id = p.project_id AND earlier.version_id = p.version_id
      AND (earlier.published_at, earlier.observation_id) < (p.published_at, p.observation_id)
  )
  AND ($5 = 'new_version') = EXISTS (
    SELECT 1 FROM source_publications earlier
    WHERE earlier.project_id = p.project_id
      AND (earlier.published_at, earlier.observation_id) < (p.published_at, p.observation_id)
  )
ORDER BY p.published_at DESC, p.observation_id DESC
LIMIT $6`

func (s *Reader) CheckArchiveEvents(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `SELECT project_id, receipt_json, published_at, observation_id, source_run_id
FROM mirror.catalog_publication_operations WHERE false`)
	if err != nil {
		return err
	}
	return rows.Close()
}

func (s *Reader) ListArchiveEvents(ctx context.Context, filter ArchiveEventFilter) ([]ArchiveEventRow, error) {
	var before *time.Time
	var observationID int64
	if filter.Before != nil {
		before = &filter.Before.PublishedAt
		observationID = filter.Before.ObservationID
	}
	rows, err := s.db.QueryContext(ctx, archiveEventSQL, filter.From, filter.To, before, observationID, filter.Kind, filter.Limit)
	if err != nil {
		return nil, archiveEventReadError(ctx, err)
	}
	defer rows.Close()
	items := make([]ArchiveEventRow, 0, filter.Limit)
	for rows.Next() {
		item := ArchiveEventRow{}
		if err := rows.Scan(&item.ProjectID, &item.VersionID, &item.PublishedAt, &item.ObservationID, &item.CollectionStatus, &item.RunID); err != nil {
			return nil, err
		}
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
