package collection

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/archiveerr"
	"github.com/goplus/rescratch/api/catalog"
	"github.com/goplus/rescratch/model"
)

// settlement 是发布计划里保存的本地结算事实，与发给 Git Server 的请求分开保存。
type settlement struct {
	Missing                []model.MissingAsset `json:"missing"`
	KeepSource             bool                 `json:"keepSource"`
	Source                 string               `json:"source"`
	Modified               *time.Time           `json:"modified"`
	ObservedAt             time.Time            `json:"observedAt"`
	ErrorCode              string               `json:"errorCode"`
	AuthenticationFailures int                  `json:"authenticationFailures,omitempty"`
}

// 回执校验只读取原请求的状态，以及是否发布了源码或元数据。
type receiptRequestFields struct {
	Status   model.CollectionResultStatus `json:"collectionStatus"`
	Source   *struct{}                    `json:"source"`
	Metadata *struct{}                    `json:"metadata"`
}

// 未收录的作品在请求无元数据时只生成回执。只有发布了源码才核对版本、提交和缺件。
func checkReceipt(receipt catalog.Receipt, saved settlement, request receiptRequestFields) error {
	mismatch := func(reason string) error {
		return &archiveerr.Error{Kind: archiveerr.Conflict, Code: "PUBLICATION_RECEIPT_MISMATCH",
			Cause: fmt.Errorf("publication receipt does not match the request: %s", reason)}
	}
	if receipt.ObservationID == nil && (request.Metadata != nil || request.Source != nil) {
		return mismatch("observation is missing")
	}
	if receipt.ObservationID != nil && *receipt.ObservationID <= 0 {
		return mismatch("observation ID must be positive")
	}
	if request.Source == nil {
		if receipt.VersionID != nil || receipt.CommitID != nil {
			return mismatch("request published no source but the receipt names a version or commit")
		}
		if len(receipt.MissingAssets) != 0 {
			return mismatch("request published no source but the receipt lists missing assets")
		}
		return nil
	}
	if receipt.VersionID == nil || *receipt.VersionID != saved.Source {
		return mismatch("version does not match the published source")
	}
	if receipt.CommitID == nil || *receipt.CommitID == "" {
		return mismatch("commit is missing")
	}
	want := make(map[string]string, len(saved.Missing))
	for _, asset := range saved.Missing {
		want[asset.MD5Ext] = string(asset.Reason)
	}
	got := make(map[string]string, len(receipt.MissingAssets))
	for _, asset := range receipt.MissingAssets {
		got[asset.MD5Ext] = string(asset.Reason)
	}
	if len(want) != len(got) {
		return mismatch("missing assets differ from the local settlement")
	}
	for name, reason := range want {
		if got[name] != reason {
			return mismatch("missing assets differ from the local settlement")
		}
	}
	return nil
}

func (s *Worker) replay(ctx context.Context, run uuid.UUID, id int64) error {
	ctx, cancel := withStageCancellation(ctx)
	defer cancel(nil)
	ctx, endPublish := measure(ctx, "publishing")
	defer endPublish()
	return s.replayPublication(ctx, run, id, endPublish)
}

func (s *Worker) replayPublication(ctx context.Context, run uuid.UUID, id int64, endPublish func()) error {
	var publicationID sql.NullString
	var repo string
	var body, local []byte
	err := s.pg.DB.QueryRowContext(ctx, `SELECT publication_id,repo_id,request,publication FROM sync.sync_commit_plans WHERE run_id=$1 AND project_id=$2`, run, id).Scan(&publicationID, &repo, &body, &local)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	// Pre-HTTP plans have no publication ID and cannot be replayed safely.
	var settleStart time.Time
	reject := func(code string) error {
		endPublish()
		if settleStart.IsZero() {
			settleStart = time.Now()
		}
		return s.pg.settleUpdate(ctx, run, id, settleStart, nil, `UPDATE sync.collection_run_results SET status='failed',finished_at=now(),retry_after=NULL,error_code=$3,publication_id=$4,repo_id=$5
 WHERE run_id=$1 AND project_id=$2 AND status IN ('pending','collecting')`, run, id, code, publicationID, repo)
	}
	if !publicationID.Valid {
		return reject("LEGACY_PUBLICATION_PLAN")
	}
	var saved settlement
	var original receiptRequestFields
	if err := json.Unmarshal(local, &saved); err != nil {
		return reject("INVALID_PUBLICATION_PLAN")
	}
	if err := json.Unmarshal(body, &original); err != nil {
		return reject("INVALID_PUBLICATION_PLAN")
	}
	key := publicationID.String
	receipt, err := s.catalog.Publish(ctx, id, key, body)
	if archiveerr.NeedsObjects(err) {
		repaired, repairErr := s.repairObjects(ctx, requestKey{run, id}, body)
		if repairErr != nil {
			err = repairErr
		} else if !repaired {
			return reject(archiveerr.Code(err))
		} else {
			receipt, err = s.catalog.Publish(ctx, id, key, body)
		}
	}
	endPublish()
	settleStart = time.Now()
	if err != nil {
		if errors.Is(err, archiveerr.Authentication) {
			return s.recordPublicationAuthenticationFailure(ctx, run, id, key, err)
		}
		if errors.Is(err, archiveerr.Permission) || errors.Is(err, archiveerr.Conflict) {
			// A definitive rejection never advances the source watermark. Retain the request for diagnosis.
			return reject(taskCode(err, "TASK_REJECTED"))
		}
		return err
	}
	if receipt.ProjectID != id || receipt.PublicationID != key || receipt.RepoID != repo || receipt.Status != original.Status {
		return reject("PUBLICATION_RECEIPT_MISMATCH")
	}
	if err := checkReceipt(receipt, saved, original); err != nil {
		return reject(archiveerr.Code(err))
	}
	if receipt.MissingAssets != nil && len(receipt.MissingAssets) > 0 {
		saved.Missing = receipt.MissingAssets
	}
	if saved.Missing == nil {
		saved.Missing = []model.MissingAsset{}
	}
	missing, err := json.Marshal(saved.Missing)
	if err != nil {
		return err
	}
	fixedReceipt, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	tx, err := s.pg.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE sync.collection_run_results SET status=$3,observation_id=$4,version_id=$5,repo_id=$6,commit_id=$7,
 missing_asset_count=$8,missing_assets=$9,finished_at=now(),error_code=nullif($10,''),publication_id=$11,receipt_json=$12
 WHERE run_id=$1 AND project_id=$2 AND status IN ('pending','collecting')`, run, id, receipt.Status, receipt.ObservationID, receipt.VersionID, repo, receipt.CommitID, len(saved.Missing), string(missing), saved.ErrorCode, key, string(fixedReceipt))
	if err != nil {
		return err
	}
	settleElapsed := time.Since(settleStart)
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("unsettled publication %s has no active task", key)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO sync.crawl_state(project_id,last_checked_at,verified_modified_at,last_file_verified_at,fail_count)
 VALUES($1,$2,$3,$4,CASE WHEN $5 THEN 1 ELSE 0 END) ON CONFLICT(project_id) DO UPDATE SET last_checked_at=greatest(crawl_state.last_checked_at,excluded.last_checked_at),
 verified_modified_at=CASE WHEN excluded.last_file_verified_at>=crawl_state.last_file_verified_at OR crawl_state.last_file_verified_at IS NULL THEN excluded.verified_modified_at ELSE crawl_state.verified_modified_at END,
 last_file_verified_at=greatest(crawl_state.last_file_verified_at,excluded.last_file_verified_at),updated_at=now(),
 fail_count=CASE WHEN excluded.last_checked_at<crawl_state.last_checked_at THEN crawl_state.fail_count WHEN $5 THEN crawl_state.fail_count+1 ELSE 0 END`, id, saved.ObservedAt, receipt.SourceModifiedAt, receipt.SourceObservedAt, receipt.Status == "failed")
	if err != nil {
		return err
	}
	if saved.KeepSource {
		err = savePendingSource(ctx, tx, model.PendingSourceRetry{
			ProjectID: id, RepoID: repo, SourceSHA256: saved.Source, ObservedAt: saved.ObservedAt, Modified: saved.Modified,
		})
	} else if receipt.VersionID != nil {
		_, err = tx.ExecContext(ctx, `DELETE FROM sync.pending_source_retries WHERE project_id=$1 AND observed_at<=$2
 AND repo_id=$3 AND source_sha256=$4 AND modified IS NOT DISTINCT FROM $5`, id, saved.ObservedAt, repo, saved.Source, saved.Modified)
	} else if receipt.Status == "inaccessible" {
		_, err = tx.ExecContext(ctx, `DELETE FROM sync.pending_source_retries WHERE project_id=$1 AND observed_at<=$2`, id, saved.ObservedAt)
	}
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM sync.sync_commit_plans WHERE run_id=$1 AND project_id=$2`, run, id)
	if err != nil {
		return err
	}
	return commitStats(ctx, tx, run, id, &settleElapsed)
}

func savePendingSource(ctx context.Context, tx *sql.Tx, pending model.PendingSourceRetry) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO sync.pending_source_retries(project_id,repo_id,source_sha256,observed_at,modified) VALUES($1,$2,$3,$4,$5)
 ON CONFLICT(project_id) DO UPDATE SET repo_id=excluded.repo_id,source_sha256=excluded.source_sha256,observed_at=excluded.observed_at,modified=excluded.modified
 WHERE excluded.observed_at>pending_source_retries.observed_at`, pending.ProjectID, pending.RepoID, pending.SourceSHA256, pending.ObservedAt, pending.Modified)
	return err
}

// The existing local settlement JSON keeps the authentication count across restarts.
// Counting the failure and settling the last attempt are atomic.
func (s *Worker) recordPublicationAuthenticationFailure(ctx context.Context, run uuid.UUID, id int64, key string, cause error) error {
	return s.pg.settleUpdate(ctx, run, id, time.Now(), nil, `WITH counted AS (
 UPDATE sync.sync_commit_plans SET publication=jsonb_set(publication, '{authenticationFailures}',
 to_jsonb(coalesce((publication->>'authenticationFailures')::integer,0)+1))
 WHERE run_id=$1 AND project_id=$2 AND publication_id=$3
 RETURNING repo_id,(publication->>'authenticationFailures')::integer AS failures
 )
 UPDATE sync.collection_run_results r
 SET status=CASE WHEN counted.failures >= $5 THEN 'failed' ELSE 'pending' END,
     finished_at=CASE WHEN counted.failures >= $5 THEN now() END,
     error_code=CASE WHEN counted.failures >= $5 THEN $4 END,
     phase=CASE WHEN counted.failures >= $5 THEN r.phase END,
     retry_since=CASE WHEN counted.failures < $5 THEN now() END,
     retry_after=CASE WHEN counted.failures < $5 THEN now() + $6::double precision * r.attempt_count * interval '1 second' END,
     publication_id=$3,repo_id=counted.repo_id
 FROM counted WHERE r.run_id=$1 AND r.project_id=$2 AND r.status IN ('pending','collecting')`,
		run, id, key, taskCode(cause, "UNAUTHENTICATED"), maxAuthenticationAttempts, s.pg.RetryBackoff.Seconds())
}
