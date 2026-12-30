package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/lib/pq"
)

func (s *Service) Publish(ctx context.Context, publisher, key string, id int64, p archive.ProjectPublication) (archive.PublicationReceipt, bool, error) {
	var receipt archive.PublicationReceipt
	if err := validatePublication(id, &p); err != nil {
		return receipt, false, err
	}
	body, err := json.Marshal(p)
	if err != nil {
		return receipt, false, err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(body))
	pub := archive.Publication{Key: archive.PublicationKey{Publisher: publisher, ID: key}, ProjectID: id, Digest: digest, Body: body}
	if s.metadata != nil || p.RawMetadata != nil || p.Thumbnail != nil {
		raw, found, err := s.replay(ctx, pub)
		if err != nil {
			return receipt, false, err
		}
		if found {
			return decodeReplay(raw)
		}
	}
	result, created, err := s.execute(ctx, pub, p)
	if err != nil {
		return receipt, false, err
	}
	if created {
		return result.receipt, true, nil
	}
	return decodeReplay(result.raw)
}

func decodeReplay(raw archive.Receipt) (archive.PublicationReceipt, bool, error) {
	var receipt archive.PublicationReceipt
	err := json.Unmarshal(raw, &receipt)
	return receipt, false, err
}

// New publications already have a typed receipt. Replays retain the stored JSON.
type publicationResult struct {
	receipt archive.PublicationReceipt
	raw     archive.Receipt
}

func (s *Service) Execute(ctx context.Context, pub archive.Publication) (archive.Receipt, bool, error) {
	id := pub.ProjectID
	var p archive.ProjectPublication
	if err := json.Unmarshal(pub.Body, &p); err != nil {
		return nil, false, err
	}
	if err := validatePublication(id, &p); err != nil {
		return nil, false, err
	}
	if fmt.Sprintf("%x", sha256.Sum256(pub.Body)) != pub.Digest {
		return nil, false, archive.ErrPublicationMismatch
	}
	result, created, err := s.execute(ctx, pub, p)
	return result.raw, created, err
}

func (s *Service) replay(ctx context.Context, pub archive.Publication) (archive.Receipt, bool, error) {
	record, found, err := s.Lookup(ctx, pub.Key)
	return archive.Replay(pub, record, found, err)
}

func (s *Service) execute(ctx context.Context, pub archive.Publication, p archive.ProjectPublication) (publicationResult, bool, error) {
	id, key, publisher := pub.ProjectID, pub.Key.ID, pub.Key.Publisher
	var ref metadataRef
	if s.metadata != nil && p.Metadata != nil {
		if p.Result != "metadata" {
			return publicationResult{}, false, ErrInvalidArgument
		}
		var err error
		ref, err = s.storeMetadata(ctx, id, p)
		if err != nil {
			return publicationResult{}, false, err
		}
	}
	if p.RawMetadata != nil || p.Thumbnail != nil {
		if err := s.validateAttachments(ctx, p, id); err != nil {
			return publicationResult{}, false, err
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return publicationResult{}, false, err
	}
	defer tx.Rollback()
	// The publication lock also serializes retries against another project using the same key.
	_, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,11))`, publisher+"/"+key)
	if err != nil {
		return publicationResult{}, false, err
	}
	scoped := *s
	scoped.tx = tx
	replay, found, err := scoped.replay(ctx, pub)
	if err != nil || found {
		return publicationResult{raw: replay}, false, err
	}
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1::bigint)`, id); err != nil {
		return publicationResult{}, false, err
	}
	receipt := archive.PublicationReceipt{ProjectID: id, RepoID: p.RepoID, PublicationID: key, Status: p.Status, PublishedAt: time.Now().UTC().Truncate(time.Microsecond), MissingAssets: []archive.MissingAsset{}}
	project, err := scoped.Project(ctx, id)
	if err != nil && !errors.Is(err, archive.ErrProjectAbsent) {
		return publicationResult{}, false, err
	}
	if p.Result == archivebase.ObservationResultMetadata {
		receipt.IndexedNew = new(errors.Is(err, archive.ErrProjectAbsent))
		receipt.ObservedModifiedAt = p.Metadata.History.Modified
	}
	if project.RepoID != nil && *project.RepoID != p.RepoID {
		return publicationResult{}, false, archive.ErrInvalidArgument
	}
	var runID *uuid.UUID
	var provenance archive.Provenance
	if p.Provenance != nil {
		provenance = *p.Provenance
	}
	if provenance.RunID != nil {
		parsed, err := uuid.Parse(*provenance.RunID)
		if err != nil {
			return publicationResult{}, false, ErrInvalidArgument
		}
		runID = &parsed
	}
	if err == nil || p.Metadata != nil {
		if err = scoped.writeObservation(ctx, id, publisher, key, p, ref, runID, &receipt); err != nil {
			return publicationResult{}, false, err
		}
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		return publicationResult{}, false, err
	}
	err = scoped.RecordPublication(ctx, archive.PublicationRecord{Key: pub.Key, ProjectID: id, Digest: pub.Digest, Receipt: archive.Receipt(raw), SourceRunID: (*[16]byte)(runID), SourceTaskID: provenance.TaskID, ObservationID: receipt.ObservationID, PublishedAt: receipt.PublishedAt})
	if err != nil {
		return publicationResult{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return publicationResult{}, false, err
	}
	return publicationResult{receipt: receipt, raw: archive.Receipt(raw)}, true, nil
}

func (s *Service) writeObservation(ctx context.Context, id int64, publisher, key string, p archive.ProjectPublication, ref metadataRef, runID *uuid.UUID, r *archive.PublicationReceipt) error {
	if s.tx == nil {
		return errors.New("writeObservation requires a scoped transaction")
	}
	var meta, metrics json.RawMessage
	var modified *time.Time
	if p.Metadata != nil {
		modified = p.Metadata.History.Modified
	}
	if s.metadata != nil && p.Metadata != nil {
		var err error
		meta, metrics, err = workObservation(ref, p)
		if err != nil {
			return err
		}
	} else {
		if p.Metadata != nil {
			meta, _ = json.Marshal(p.Metadata)
		}
		if p.Metrics != nil {
			metrics, _ = json.Marshal(p.Metrics)
		}
	}
	status := "active"
	if p.Result == "gone" {
		status = "gone"
	} else if p.Result == "error" && p.Metadata == nil {
		status = "error"
	}
	// A metadata-only failure may precede the first source snapshot.
	_, err := s.tx.ExecContext(ctx, `INSERT INTO mirror.projects(project_id,status,status_since,first_seen_at,last_observed_at)
 VALUES ($1,$2,$3,$3,$3) ON CONFLICT(project_id) DO NOTHING`, id, status, p.ObservedAt)
	if err != nil {
		return err
	}
	var source *archive.Object
	missing := []archive.MissingAsset{}
	if p.Source != nil {
		source = &archive.Object{SHA256: p.Source.SHA256, Size: p.Source.Size}
		sourceID, err := s.objectID(ctx, p.RepoID, source, "")
		if err != nil {
			return err
		}
		missing, err = s.writeVersion(ctx, id, p, *sourceID, r)
		if err != nil {
			return err
		}
	}
	if p.Source != nil {
		r.MissingAssets = missing
		r.FilesComplete = new(len(missing) == 0)
	}
	var summary archive.RequestSummary
	if p.RequestSummary != nil {
		summary = *p.RequestSummary
	}
	statusAtCollection := archivebase.ObservationCollectionStatus(p.Status)
	observation, err := s.Observe(ctx, archive.Observation{
		ProjectID: id, RunID: (*[16]byte)(runID), ObservedAt: p.ObservedAt, Result: p.Result, RawMetadata: p.RawMetadata, Source: source, VersionID: r.VersionID, UpstreamModifiedAt: modified,
		RequestCount: summary.RequestCount, ResponseBytes: summary.ResponseBytes, DurationMS: summary.DurationMS, ErrorCode: &p.ErrorCode, RepoID: &p.RepoID, CommitID: r.CommitID, CollectionStatus: &statusAtCollection, MissingAssets: &missing, Attributes: meta, Metrics: metrics, Thumbnail: p.Thumbnail, PublisherID: &publisher, PublicationID: &key,
	})
	if err != nil {
		return err
	}
	r.ObservationID = &observation
	// At equal timestamps the new observation sorts last by observation_id.
	_, err = s.tx.ExecContext(ctx, `UPDATE mirror.projects p SET status_since=CASE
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
	if s.metadata != nil {
		return s.indexMetadata(ctx, id, p)
	}
	if err = updateCatalogHistory(ctx, s.tx, id, p, r); err != nil {
		return err
	}
	err = s.tx.QueryRowContext(ctx, `SELECT observed_at,upstream_modified_at FROM mirror.observations WHERE project_id=$1 AND result='ok'
 ORDER BY observed_at DESC,observation_id DESC LIMIT 1`, id).Scan(&r.SourceObservedAt, &r.SourceModifiedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	return err
}

func (s *Service) writeVersion(ctx context.Context, id int64, p archive.ProjectPublication, source int64, r *archive.PublicationReceipt) ([]archive.MissingAsset, error) {
	version := p.Source.SHA256
	var previous *string
	var late bool
	head, err := s.repository.HeadInTx(ctx, s.tx, p.RepoID, true)
	if err != nil {
		return nil, err
	}
	assetNames := make([]string, len(p.Assets))
	for i, asset := range p.Assets {
		assetNames[i] = asset.MD5Ext
	}
	var omittedAsset bool
	err = s.tx.QueryRowContext(ctx, `SELECT (SELECT commit_id FROM mirror.project_versions WHERE project_id=$1 AND version_id=$2),
 EXISTS(SELECT 1 FROM mirror.observations WHERE project_id=$1 AND result='ok' AND observed_at>$3),
 EXISTS(SELECT 1 FROM mirror.project_version_assets WHERE project_id=$1 AND version_id=$2 AND md5ext <> ALL($4::text[]))`, id, version, p.ObservedAt, pq.Array(assetNames)).Scan(&previous, &late, &omittedAsset)
	if err != nil {
		return nil, err
	}
	if omittedAsset {
		return nil, ErrInvalidArgument
	}
	commit, improves, err := s.publishSnapshot(ctx, p, previous, head, late)
	if err != nil {
		return nil, err
	}
	r.VersionID = &version
	r.CommitID = &commit
	_, err = s.tx.ExecContext(ctx, `UPDATE mirror.projects SET repo_id=$2 WHERE project_id=$1 AND repo_id IS NULL`, id, p.RepoID)
	if err != nil {
		return nil, err
	}
	var missing = []archive.MissingAsset{}
	for _, a := range p.Assets {
		if a.Status != "ok" {
			missing = append(missing, archive.MissingAsset{MD5Ext: a.MD5Ext, Reason: archivebase.VersionAssetStatus(a.Status)})
		}
	}
	if improves {
		_, err = s.tx.ExecContext(ctx, `INSERT INTO mirror.project_versions(project_id,version_id,format,byte_size,project_blob_id,first_seen_at,asset_count,missing_asset_count,complete,repo_id,commit_id)
 VALUES($1,$2,$3,$4,$5,$6,$7,$8,$8=0,$9,$10) ON CONFLICT(project_id,version_id) DO UPDATE SET first_seen_at=least(project_versions.first_seen_at,excluded.first_seen_at),
 repo_id=excluded.repo_id,commit_id=excluded.commit_id,asset_count=excluded.asset_count,missing_asset_count=excluded.missing_asset_count,complete=excluded.complete`,
			id, version, p.Source.Format, p.Source.Size, source, p.ObservedAt, len(p.Assets), len(missing), p.RepoID, commit)
	} else {
		_, err = s.tx.ExecContext(ctx, `UPDATE mirror.project_versions SET first_seen_at=$3
 WHERE project_id=$1 AND version_id=$2 AND first_seen_at>$3`, id, version, p.ObservedAt)
	}
	if err != nil {
		return nil, err
	}
	if len(p.Assets) > 0 {
		if err = s.writeAssets(ctx, id, p, improves); err != nil {
			return nil, err
		}
	}
	return missing, nil
}

// publishSnapshot chooses which immutable files describe this observation. A late or
// less complete observation can have its own snapshot without moving the main ref.
func (s *Service) publishSnapshot(ctx context.Context, p archive.ProjectPublication, previous, head *string, late bool) (string, bool, error) {
	cache := make(map[string][]archive.File)
	filesAt := func(commit string) ([]archive.File, error) {
		if files, ok := cache[commit]; ok {
			return files, nil
		}
		files, err := s.repository.FilesInTx(ctx, s.tx, p.RepoID, commit)
		if err == nil {
			cache[commit] = files
		}
		return files, err
	}

	files := p.Snapshot.Files
	if p.Snapshot.Kind == archivebase.SnapshotKindReuse {
		var err error
		files, err = filesAt(p.Snapshot.CommitID)
		if err != nil {
			return "", false, err
		}
	} else if err := archive.CheckHead(p.Snapshot.Kind, p.Snapshot.ExpectedHead, head); err != nil {
		return "", false, err
	}
	if err := checkFiles(p, files); err != nil {
		return "", false, err
	}

	tree := func(id string, files []archive.File) *archive.Tree {
		return &archive.Tree{CommitID: id, Files: files}
	}
	load := func(id *string) (*archive.Tree, error) {
		if id == nil {
			return nil, nil
		}
		files, err := filesAt(*id)
		if err != nil {
			return nil, err
		}
		return tree(*id, files), nil
	}
	candidate := tree(p.Snapshot.CommitID, files)
	candidate.Kind = p.Snapshot.Kind
	candidate.ExpectedHead = p.Snapshot.ExpectedHead
	old, err := load(previous)
	if err != nil {
		return "", false, err
	}
	current, err := load(head)
	if err != nil {
		return "", false, err
	}
	trees := archive.Trees{Snapshot: *candidate, Previous: old, Current: current}
	decision, improves, err := trees.Decision(late)
	if err != nil {
		return "", false, err
	}
	commit, err := s.repository.ApplyInTx(ctx, s.tx, p.RepoID, decision, trees)
	return commit.CommitID, improves, err
}

// 在发布事务中复核所有对象。即使复用已有版本，也不能跳过仓库、大小及双摘要校验。
// 先按文件名排序再写共享素材，所有版本保持相同的加锁顺序。
func (s *Service) writeAssets(ctx context.Context, id int64, p archive.ProjectPublication, improves bool) error {
	raw, err := json.Marshal(p.Assets)
	if err != nil {
		return err
	}
	for _, a := range p.Assets {
		if a.Object != nil && (!sha256Pattern.MatchString(a.SHA256) || a.Size < 0) {
			return ErrInvalidArgument
		}
	}
	var valid bool
	err = s.tx.QueryRowContext(ctx, `WITH input AS MATERIALIZED (
 SELECT * FROM jsonb_to_recordset($1) AS x(md5ext text,status text,sha256 text,size bigint)),
 checked AS MATERIALIZED (
 SELECT a.*,b.blob_id
 FROM input a LEFT JOIN mirror.repository_objects r ON r.repo_id=$2 AND r.sha256=a.sha256
 LEFT JOIN mirror.blobs b ON b.blob_id=r.blob_id AND b.byte_size=a.size
 AND b.verification_status='verified' AND b.storage_encoding='identity'
 AND ((b.blob_kind='asset' AND b.hash_algorithm='md5' AND b.content_hash=left(a.md5ext,32))
 OR EXISTS (SELECT FROM mirror.blob_digests d WHERE d.blob_id=b.blob_id AND d.algorithm='md5' AND d.digest=left(a.md5ext,32)))),
 verified AS (SELECT NOT EXISTS(SELECT FROM checked WHERE status='ok' AND blob_id IS NULL) AS ok),
 upserted AS (
 INSERT INTO mirror.assets(md5ext,asset_id,data_format,blob_id,content_sha256,status,first_seen_at,last_seen_at,last_checked_at)
 SELECT md5ext,split_part(md5ext,'.',1),split_part(md5ext,'.',2),blob_id,sha256,
 CASE WHEN blob_id IS NOT NULL THEN 'verified' ELSE status END,$3,$3,$3
 FROM checked WHERE $4 AND (SELECT ok FROM verified) ORDER BY md5ext COLLATE "C"
 ON CONFLICT(md5ext) DO UPDATE SET
 blob_id=coalesce(excluded.blob_id,assets.blob_id),content_sha256=coalesce(excluded.content_sha256,assets.content_sha256),
 status=CASE WHEN excluded.blob_id IS NULL AND assets.blob_id IS NOT NULL THEN assets.status ELSE excluded.status END,
 last_seen_at=greatest(assets.last_seen_at,excluded.last_seen_at),last_checked_at=greatest(assets.last_checked_at,excluded.last_checked_at)
 RETURNING md5ext),
 linked AS (
 INSERT INTO mirror.project_version_assets(project_id,version_id,md5ext,status,first_seen_at,last_checked_at)
 SELECT $5,$6,md5ext,status,$3,$3 FROM checked JOIN upserted USING(md5ext)
 ON CONFLICT(project_id,version_id,md5ext) DO UPDATE SET status=excluded.status,last_checked_at=excluded.last_checked_at)
 SELECT ok FROM verified`, string(raw), p.RepoID, p.ObservedAt, improves, id, p.Source.SHA256).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return ErrObjectRequired
	}
	return nil
}
