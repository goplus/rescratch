package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/archive"
)

var _ archive.CatalogStore = (*Service)(nil)

type publicationDB interface {
	rowQueryer
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (s *Service) publicationDB() publicationDB {
	if s.tx != nil {
		return s.tx
	}
	return s.db
}

// Project reads the identity and repository mapping required to publish under the project lock.
func (s *Service) Project(ctx context.Context, id int64) (archive.Project, error) {
	var p archive.Project
	var exists bool
	err := s.publicationDB().QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT repo_id FROM mirror.projects WHERE project_id=$1)`, id).Scan(&exists, &p.RepoID)
	if err == nil && !exists {
		err = archive.ErrProjectAbsent
	}
	p.ProjectID = id
	return p, err
}

func (s *Service) Lookup(ctx context.Context, key archive.PublicationKey) (archive.PublicationRecord, bool, error) {
	return lookupPublication(ctx, s.publicationDB(), key)
}

func lookupPublication(ctx context.Context, db rowQueryer, key archive.PublicationKey) (archive.PublicationRecord, bool, error) {
	record := archive.PublicationRecord{Key: key}
	var raw []byte
	err := db.QueryRowContext(ctx, `SELECT project_id,request_sha256,receipt_json FROM mirror.catalog_publication_operations WHERE publisher_id=$1 AND publication_id=$2`, key.Publisher, key.ID).Scan(&record.ProjectID, &record.Digest, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return archive.PublicationRecord{}, false, nil
	}
	record.Receipt = raw
	return record, err == nil, err
}

func (s *Service) RecordPublication(ctx context.Context, r archive.PublicationRecord) error {
	_, err := s.publicationDB().ExecContext(ctx, `INSERT INTO mirror.catalog_publication_operations(publisher_id,publication_id,project_id,request_sha256,receipt_json,source_run_id,source_task_id,observation_id,published_at) VALUES ($1,$2,$3,$4,$5,$6,nullif($7,''),$8,$9)`, r.Key.Publisher, r.Key.ID, r.ProjectID, r.Digest, string(r.Receipt), (*uuid.UUID)(r.SourceRunID), r.SourceTaskID, r.ObservationID, r.PublishedAt)
	return err
}

func jsonColumn(raw json.RawMessage) any {
	if raw == nil {
		return nil
	}
	return string(raw)
}

func (s *Service) Observe(ctx context.Context, o archive.Observation) (archive.ObservationID, error) {
	var missing json.RawMessage
	if o.MissingAssets != nil {
		if *o.MissingAssets == nil {
			missing = json.RawMessage("[]")
		} else {
			raw, err := json.Marshal(*o.MissingAssets)
			if err != nil {
				return 0, err
			}
			missing = raw
		}
	}
	repo := archive.ProjectRepoID(o.ProjectID)
	if o.RepoID != nil {
		repo = *o.RepoID
	}
	raw, err := s.objectID(ctx, repo, o.RawMetadata, "")
	if err != nil {
		return 0, err
	}
	source, err := s.objectID(ctx, repo, o.Source, "")
	if err != nil {
		return 0, err
	}
	thumb, err := s.objectID(ctx, repo, o.Thumbnail, "")
	if err != nil {
		return 0, err
	}
	var id archive.ObservationID
	err = s.publicationDB().QueryRowContext(ctx, `INSERT INTO mirror.observations(project_id,run_id,observed_at,result,metadata_blob_id,project_blob_id,version_id,upstream_modified_at,
 request_count,response_bytes,duration_ms,error_code,repo_id,commit_id,collection_status,missing_assets,attributes,metrics,thumbnail_blob_id,files_complete,publisher_id,publication_id)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,nullif($12,''),CASE WHEN $14::text IS NULL THEN NULL ELSE $13 END,$14,$15,$16,$17,$18,$19,CASE WHEN $7::char(64) IS NULL THEN NULL ELSE jsonb_array_length($16::jsonb)=0 END,$20,$21)
 RETURNING observation_id`, o.ProjectID, (*uuid.UUID)(o.RunID), o.ObservedAt, o.Result, raw, source, o.VersionID, o.UpstreamModifiedAt, o.RequestCount, o.ResponseBytes, o.DurationMS, o.ErrorCode, o.RepoID, o.CommitID, o.CollectionStatus, jsonColumn(missing), jsonColumn(o.Attributes), jsonColumn(o.Metrics), thumb, o.PublisherID, o.PublicationID).Scan(&id)
	return id, err
}
