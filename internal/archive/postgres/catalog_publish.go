package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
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
	pub := archive.Publication{Key: archive.PublicationKey{Publisher: publisher, ID: key}, ProjectID: id, Digest: digest}
	raw, found, err := s.replay(ctx, pub)
	if err != nil {
		return receipt, false, err
	}
	if found {
		return decodeReplay(raw)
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

func (s *Service) replay(ctx context.Context, pub archive.Publication) (archive.Receipt, bool, error) {
	record, found, err := s.Lookup(ctx, pub.Key)
	return archive.Replay(pub, record, found, err)
}

func (s *Service) execute(ctx context.Context, pub archive.Publication, p archive.ProjectPublication) (publicationResult, bool, error) {
	id, key, publisher := pub.ProjectID, pub.Key.ID, pub.Key.Publisher
	var ref metadataRef
	if p.Metadata != nil {
		var err error
		ref, err = s.storeMetadata(ctx, id, p)
		if err != nil {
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
		var err error
		meta, metrics, err = workObservation(ref, p)
		if err != nil {
			return err
		}
	}
	status := "active"
	if p.Result == "gone" {
		status = "gone"
	}
	// A metadata-only failure may precede the first source snapshot.
	_, err := s.tx.ExecContext(ctx, `INSERT INTO mirror.projects(project_id,status,status_since,first_seen_at,last_observed_at)
 VALUES ($1,$2,$3,$3,$3) ON CONFLICT(project_id) DO NOTHING`, id, status, p.ObservedAt)
	if err != nil {
		return err
	}
	var summary archive.RequestSummary
	if p.RequestSummary != nil {
		summary = *p.RequestSummary
	}
	statusAtCollection := archivebase.ObservationCollectionStatus(p.Status)
	observation, err := s.Observe(ctx, archive.Observation{
		ProjectID: id, RunID: (*[16]byte)(runID), ObservedAt: p.ObservedAt, Result: p.Result, UpstreamModifiedAt: modified,
		RequestCount: summary.RequestCount, ResponseBytes: summary.ResponseBytes, DurationMS: summary.DurationMS, ErrorCode: &p.ErrorCode, CollectionStatus: &statusAtCollection, Attributes: meta, Metrics: metrics, PublisherID: &publisher, PublicationID: &key,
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
	return s.indexMetadata(ctx, id, p)
}
