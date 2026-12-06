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

func (s *Worker) replay(ctx context.Context, run uuid.UUID, id int64) error {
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
	reject := func(code string) error {
		_, err := s.pg.DB.ExecContext(ctx, `UPDATE sync.collection_run_results SET status='failed',finished_at=now(),error_code=$3,publication_id=$4,repo_id=$5
 WHERE run_id=$1 AND project_id=$2 AND status IN ('pending','collecting')`, run, id, code, publicationID, repo)
		return err
	}
	if !publicationID.Valid {
		return reject("LEGACY_PUBLICATION_PLAN")
	}
	key := publicationID.String
	receipt, err := s.catalog.Publish(ctx, id, key, body)
	if archiveerr.NeedsObjects(err) {
		repaired, repairErr := s.repairObjects(ctx, requestKey{run, id}, body)
		if repairErr != nil {
			return s.pg.settleAccessError(ctx, run, id, repairErr)
		}
		if !repaired {
			return reject(archiveerr.Code(err))
		}
		receipt, err = s.catalog.Publish(ctx, id, key, body)
	}
	if err != nil {
		if errors.Is(err, archiveerr.Authentication) {
			return s.recordPublicationAuthenticationFailure(ctx, run, id, key, err)
		}
		if errors.Is(err, archiveerr.Permission) || errors.Is(err, archiveerr.Conflict) {
			// A definitive rejection never advances the source watermark. Retain the request for diagnosis.
			return reject(archiveerr.Code(err))
		}
		return err
	}
	var saved settlement
	if err = json.Unmarshal(local, &saved); err != nil {
		return err
	}
	var original struct {
		Status model.CollectionResultStatus `json:"collectionStatus"`
	}
	if err = json.Unmarshal(body, &original); err != nil {
		return err
	}
	if receipt.ProjectID != id || receipt.PublicationID != key || receipt.RepoID != repo || receipt.Status != original.Status {
		return &archiveerr.Error{Kind: archiveerr.Transient, Cause: fmt.Errorf("publication receipt does not match project %d", id)}
	}
	// 回执里带版本时必须与本地结算事实一致，避免把别的发布当作本次结果。
	if saved.Source != "" && receipt.VersionID != nil && *receipt.VersionID != saved.Source {
		return &archiveerr.Error{Kind: archiveerr.Transient, Cause: fmt.Errorf("publication receipt does not match the published source of project %d", id)}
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
		_, err = tx.ExecContext(ctx, `INSERT INTO sync.pending_source_retries(project_id,repo_id,source_sha256,observed_at,modified) VALUES($1,$2,$3,$4,$5)
 ON CONFLICT(project_id) DO UPDATE SET repo_id=excluded.repo_id,source_sha256=excluded.source_sha256,observed_at=excluded.observed_at,modified=excluded.modified
 WHERE excluded.observed_at>=pending_source_retries.observed_at`, id, repo, saved.Source, saved.ObservedAt, saved.Modified)
	} else if receipt.VersionID != nil || receipt.Status == "inaccessible" {
		_, err = tx.ExecContext(ctx, `DELETE FROM sync.pending_source_retries WHERE project_id=$1 AND observed_at<=$2`, id, saved.ObservedAt)
	}
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM sync.sync_commit_plans WHERE run_id=$1 AND project_id=$2`, run, id)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// The existing local settlement JSON keeps the authentication count across restarts.
// Counting the failure and settling the last attempt are atomic.
func (s *Worker) recordPublicationAuthenticationFailure(ctx context.Context, run uuid.UUID, id int64, key string, cause error) error {
	result, err := s.pg.DB.ExecContext(ctx, `WITH counted AS (
 UPDATE sync.sync_commit_plans SET publication=jsonb_set(publication, '{authenticationFailures}',
 to_jsonb(coalesce((publication->>'authenticationFailures')::integer,0)+1))
 WHERE run_id=$1 AND project_id=$2 AND publication_id=$3
 RETURNING repo_id,(publication->>'authenticationFailures')::integer AS failures
 )
 UPDATE sync.collection_run_results r SET status='failed',finished_at=now(),error_code=$4,publication_id=$3,repo_id=counted.repo_id
 FROM counted WHERE r.run_id=$1 AND r.project_id=$2 AND r.status IN ('pending','collecting') AND counted.failures >= $5`,
		run, id, key, archiveerr.Code(cause), maxAuthenticationAttempts)
	if err != nil {
		return err
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if updated == 0 {
		return cause
	}
	return nil
}
