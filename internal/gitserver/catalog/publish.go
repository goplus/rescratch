package catalog

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/catalog"
	"github.com/goplus/rescratch/internal/gitserver/storage"
	"github.com/goplus/rescratch/model"
	"github.com/lib/pq"
)

func (s *Service) Publish(ctx context.Context, publisher, key string, id int64, p api.Publication) (api.Receipt, bool, error) {
	var empty api.Receipt
	if err := validatePublication(id, &p); err != nil {
		return empty, false, err
	}
	body, err := json.Marshal(p)
	if err != nil {
		return empty, false, err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(body))
	if p.RawMetadata != nil || p.Thumbnail != nil {
		project, saved, receipt, err := publicationReceipt(ctx, s.db, publisher, key)
		switch {
		case err == nil:
			if project != id || saved != digest {
				return empty, false, ErrPublicationMismatch
			}
			return receipt, false, nil
		case !errors.Is(err, sql.ErrNoRows):
			return empty, false, err
		}
		if err := s.validateAttachments(ctx, p, id); err != nil {
			return empty, false, err
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return empty, false, err
	}
	defer tx.Rollback()
	// The publication lock also serializes retries against another project using the same key.
	_, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,11))`, publisher+"/"+key)
	if err != nil {
		return empty, false, err
	}
	storedID, old, receipt, err := publicationReceipt(ctx, tx, publisher, key)
	if err == nil {
		if old != digest || id != storedID {
			return empty, false, ErrPublicationMismatch
		}
		return receipt, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return empty, false, err
	}
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1::bigint)`, id); err != nil {
		return empty, false, err
	}
	receipt = api.Receipt{ProjectID: id, RepoID: p.RepoID, PublicationID: key, Status: p.Status, PublishedAt: time.Now().UTC().Truncate(time.Microsecond), MissingAssets: []model.MissingAsset{}}
	var exists bool
	var mapped *string
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT repo_id FROM mirror.projects WHERE project_id=$1)`, id).Scan(&exists, &mapped)
	if err != nil {
		return empty, false, err
	}
	if mapped != nil && *mapped != p.RepoID {
		return empty, false, storage.ErrInvalidArgument
	}
	if exists || p.Metadata != nil {
		if err = s.writeObservation(ctx, tx, id, publisher, key, p, &receipt); err != nil {
			return empty, false, err
		}
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return empty, false, err
	}
	var provenance api.Provenance
	if p.Provenance != nil {
		provenance = *p.Provenance
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO mirror.catalog_publication_operations(publisher_id,publication_id,project_id,request_sha256,receipt_json,source_run_id,source_task_id,observation_id,published_at) VALUES ($1,$2,$3,$4,$5,$6,nullif($7,''),$8,$9)`, publisher, key, id, digest, string(raw), provenance.RunID, provenance.TaskID, receipt.ObservationID, receipt.PublishedAt)
	if err != nil {
		return empty, false, err
	}
	if err := tx.Commit(); err != nil {
		return empty, false, err
	}
	return receipt, true, nil
}

func (s *Service) writeObservation(ctx context.Context, tx *sql.Tx, id int64, publisher, key string, p api.Publication, r *api.Receipt) error {
	var meta, metrics any
	var modified any
	if p.Metadata != nil {
		b, _ := json.Marshal(p.Metadata)
		meta = string(b)
		modified = p.Metadata.History.Modified
	}
	if p.Metrics != nil {
		b, _ := json.Marshal(p.Metrics)
		metrics = string(b)
	}
	status := "active"
	if p.Result == "gone" {
		status = "gone"
	} else if p.Result == "error" && p.Metadata == nil {
		status = "error"
	}
	// A metadata-only failure may precede the first source snapshot.
	_, err := tx.ExecContext(ctx, `INSERT INTO mirror.projects(project_id,status,status_since,first_seen_at,last_observed_at)
 VALUES ($1,$2,$3,$3,$3) ON CONFLICT(project_id) DO NOTHING`, id, status, p.ObservedAt)
	if err != nil {
		return err
	}
	thumb, err := s.objectID(ctx, tx, p.RepoID, p.Thumbnail, "")
	if err != nil {
		return err
	}
	raw, err := s.objectID(ctx, tx, p.RepoID, p.RawMetadata, "")
	if err != nil {
		return err
	}
	var source *int64
	missing := []model.MissingAsset{}
	if p.Source != nil {
		source, err = s.objectID(ctx, tx, p.RepoID, &api.Object{SHA256: p.Source.SHA256, Size: p.Source.Size}, "")
		if err != nil {
			return err
		}
		missing, err = s.writeVersion(ctx, tx, id, p, *source, r)
		if err != nil {
			return err
		}
	}
	if p.Source != nil {
		r.MissingAssets = missing
		r.FilesComplete = new(len(missing) == 0)
	}
	var run *uuid.UUID
	if p.Provenance != nil {
		run = p.Provenance.RunID
	}
	var summary api.RequestSummary
	if p.RequestSummary != nil {
		summary = *p.RequestSummary
	}
	missed, _ := json.Marshal(missing)
	err = tx.QueryRowContext(ctx, `INSERT INTO mirror.observations(project_id,run_id,observed_at,result,metadata_blob_id,project_blob_id,version_id,upstream_modified_at,
 request_count,response_bytes,duration_ms,error_code,repo_id,commit_id,collection_status,missing_assets,attributes,metrics,thumbnail_blob_id,files_complete,publisher_id,publication_id)
 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,nullif($12,''),CASE WHEN $14::text IS NULL THEN NULL ELSE $13 END,$14,$15,$16,$17,$18,$19,CASE WHEN $7::char(64) IS NULL THEN NULL ELSE jsonb_array_length($16::jsonb)=0 END,$20,$21)
 RETURNING observation_id`, id, run, p.ObservedAt, p.Result, raw, source, r.VersionID, modified, summary.RequestCount, summary.ResponseBytes, summary.DurationMS, p.ErrorCode,
		p.RepoID, r.CommitID, p.Status, string(missed), meta, metrics, thumb, publisher, key).Scan(&r.ObservationID)
	if err != nil {
		return err
	}
	// At equal timestamps the new observation sorts last by observation_id.
	_, err = tx.ExecContext(ctx, `UPDATE mirror.projects p SET status_since=CASE
   WHEN $2 >= last_observed_at THEN CASE WHEN status <> $3 THEN $2 ELSE status_since END
   -- A late different status splits the current interval at the next observation.
   WHEN status <> $3 AND $2 >= status_since THEN coalesce((
     SELECT min(observed_at) FROM mirror.observations WHERE project_id=$1 AND observed_at > $2
   ), last_observed_at)
   -- An earlier matching status extends the interval only if no other status intervenes.
   WHEN status = $3 AND $2 < status_since AND NOT EXISTS (
     SELECT 1 FROM mirror.observations o
     WHERE o.project_id=$1 AND o.observed_at > $2 AND o.observed_at <= p.status_since
       AND (CASE WHEN o.result='gone' THEN 'gone'
                 WHEN o.result='error' AND o.attributes IS NULL AND o.metadata_blob_id IS NULL THEN 'error'
                 ELSE 'active' END) <> p.status
   ) THEN $2
   ELSE status_since END,
 status=CASE WHEN $2>=last_observed_at THEN $3 ELSE status END,
 first_seen_at=CASE WHEN $4 THEN least(first_seen_at,$2) ELSE first_seen_at END,
 last_observed_at=greatest(last_observed_at,$2),updated_at_db=now()
 WHERE p.project_id=$1`, id, p.ObservedAt, status, p.Metadata != nil)
	if err != nil {
		return err
	}
	if err = updateCatalogHistory(ctx, tx, id, p, r); err != nil {
		return err
	}
	err = tx.QueryRowContext(ctx, `SELECT observed_at,upstream_modified_at FROM mirror.observations WHERE project_id=$1 AND result='ok'
 ORDER BY observed_at DESC,observation_id DESC LIMIT 1`, id).Scan(&r.SourceObservedAt, &r.SourceModifiedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	return err
}

func (s *Service) writeVersion(ctx context.Context, tx *sql.Tx, id int64, p api.Publication, source int64, r *api.Receipt) ([]model.MissingAsset, error) {
	version := p.Source.SHA256
	var previous *string
	var late bool
	head, err := s.repository.HeadInTx(ctx, tx, p.RepoID, true)
	if err != nil {
		return nil, err
	}
	assetNames := make([]string, len(p.Assets))
	for i, asset := range p.Assets {
		assetNames[i] = asset.MD5Ext
	}
	var omittedAsset bool
	err = tx.QueryRowContext(ctx, `SELECT (SELECT commit_id FROM mirror.project_versions WHERE project_id=$1 AND version_id=$2),
 EXISTS(SELECT 1 FROM mirror.observations WHERE project_id=$1 AND result='ok' AND observed_at>$3),
 EXISTS(SELECT 1 FROM mirror.project_version_assets WHERE project_id=$1 AND version_id=$2 AND md5ext <> ALL($4::text[]))`, id, version, p.ObservedAt, pq.Array(assetNames)).Scan(&previous, &late, &omittedAsset)
	if err != nil {
		return nil, err
	}
	if omittedAsset {
		return nil, storage.ErrInvalidArgument
	}
	commit, improves, err := s.publishSnapshot(ctx, tx, p, previous, head, late)
	if err != nil {
		return nil, err
	}
	r.VersionID = &version
	r.CommitID = &commit
	_, err = tx.ExecContext(ctx, `UPDATE mirror.projects SET repo_id=$2 WHERE project_id=$1 AND repo_id IS NULL`, id, p.RepoID)
	if err != nil {
		return nil, err
	}
	var missing = []model.MissingAsset{}
	for _, a := range p.Assets {
		if a.Status != "ok" {
			missing = append(missing, model.MissingAsset{MD5Ext: a.MD5Ext, Reason: model.MissingAssetReason(a.Status)})
		}
	}
	if improves {
		_, err = tx.ExecContext(ctx, `INSERT INTO mirror.project_versions(project_id,version_id,format,byte_size,project_blob_id,first_seen_at,asset_count,missing_asset_count,complete,repo_id,commit_id)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$8=0,$9,$10) ON CONFLICT(project_id,version_id) DO UPDATE SET first_seen_at=least(project_versions.first_seen_at,excluded.first_seen_at),
 repo_id=excluded.repo_id,commit_id=excluded.commit_id,asset_count=excluded.asset_count,missing_asset_count=excluded.missing_asset_count,complete=excluded.complete`,
			id, version, p.Source.Format, p.Source.Size, source, p.ObservedAt, len(p.Assets), len(missing), p.RepoID, commit)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE mirror.project_versions SET first_seen_at=$3
 WHERE project_id=$1 AND version_id=$2 AND first_seen_at>$3`, id, version, p.ObservedAt)
	}
	if err != nil {
		return nil, err
	}
	for _, a := range p.Assets {
		blob, err := s.objectID(ctx, tx, p.RepoID, a.Object, a.MD5Ext[:32])
		if err != nil {
			return nil, err
		}
		if !improves {
			continue
		}
		var sha *string
		status := string(a.Status)
		if blob != nil {
			sha = &a.SHA256
			status = "verified"
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO mirror.assets(md5ext,asset_id,data_format,blob_id,content_sha256,status,first_seen_at,last_seen_at,last_checked_at)
 VALUES($1,split_part($1,'.',1),split_part($1,'.',2),$2,$3,$4,$5,$5,$5) ON CONFLICT(md5ext) DO UPDATE SET
 blob_id=coalesce(excluded.blob_id,assets.blob_id),content_sha256=coalesce(excluded.content_sha256,assets.content_sha256),
 status=CASE WHEN excluded.blob_id IS NULL AND assets.blob_id IS NOT NULL THEN assets.status ELSE excluded.status END,
 last_seen_at=greatest(assets.last_seen_at,excluded.last_seen_at),last_checked_at=greatest(assets.last_checked_at,excluded.last_checked_at)`, a.MD5Ext, blob, sha, status, p.ObservedAt)
		if err != nil {
			return nil, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO mirror.project_version_assets(project_id,version_id,md5ext,status,first_seen_at,last_checked_at)
 VALUES($1,$2,$3,$4,$5,$5) ON CONFLICT(project_id,version_id,md5ext) DO UPDATE SET status=excluded.status,last_checked_at=excluded.last_checked_at`, id, version, a.MD5Ext, a.Status, p.ObservedAt)
		if err != nil {
			return nil, err
		}
	}
	return missing, nil
}

// publishSnapshot chooses which immutable files describe this observation. A late or
// less complete observation can have its own snapshot without moving the main ref.
func (s *Service) publishSnapshot(ctx context.Context, tx *sql.Tx, p api.Publication, previous, head *string, late bool) (string, bool, error) {
	cache := make(map[string][]model.RepositoryFile)
	filesAt := func(commit string) ([]model.RepositoryFile, error) {
		if files, ok := cache[commit]; ok {
			return files, nil
		}
		files, err := s.repository.FilesInTx(ctx, tx, p.RepoID, commit)
		if err == nil {
			cache[commit] = files
		}
		return files, err
	}

	files := p.Snapshot.Files
	if p.Snapshot.Kind == "reuse" {
		var err error
		files, err = filesAt(p.Snapshot.CommitID)
		if err != nil {
			return "", false, err
		}
	} else if !sameString(head, p.Snapshot.ExpectedHead) {
		return "", false, &storage.RefConflict{CurrentHead: head}
	}
	if err := checkFiles(p, files); err != nil {
		return "", false, err
	}

	present := make(map[model.RepositoryFile]bool, len(files))
	for _, f := range files {
		present[f] = true
	}
	improves := true
	if previous != nil {
		old, err := filesAt(*previous)
		if err != nil {
			return "", false, err
		}
		for _, f := range old {
			if !present[f] {
				improves = false
				break
			}
		}
	}
	sameHead := false
	if head != nil {
		current, err := filesAt(*head)
		if err != nil {
			return "", false, err
		}
		sameHead = slices.Equal(files, current)
		if !late && !improves && !slices.Equal(current, cache[*previous]) {
			// Keep this observation's poorer tree separate while reverting main to the best known tree.
			_, _, err = s.repository.CommitInTx(ctx, tx, p.RepoID, "catalog:"+uuid.NewString(), storage.SnapshotRequest{
				Mode: model.CommitModeMain, ParentCommitID: head, Files: cache[*previous],
			})
			if err != nil {
				return "", false, err
			}
		}
	}
	switch {
	case p.Snapshot.Kind == "reuse" && (late || !improves || sameHead):
		return p.Snapshot.CommitID, improves, nil
	case sameHead:
		return *head, improves, nil
	}
	mode := model.CommitModeMain
	if late || !improves {
		mode = model.CommitModeDetached
	}
	snapshot, _, err := s.repository.CommitInTx(ctx, tx, p.RepoID, "catalog:"+uuid.NewString(), storage.SnapshotRequest{Mode: mode, ParentCommitID: head, Files: files})
	return snapshot.CommitID, improves, err
}

func sameString(a, b *string) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
}
