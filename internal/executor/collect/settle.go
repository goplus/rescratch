package collect

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	executorapi "github.com/goplus/rescratch/api/executor"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

// settlement 是发布计划里保存的本地结算事实，与发给 Git Server 的请求分开保存。
type settlement struct {
	Missing                []archiveapi.MissingAsset `json:"missing"`
	KeepSource             bool                      `json:"keepSource"`
	Source                 string                    `json:"source"`
	Modified               *time.Time                `json:"modified"`
	ObservedAt             time.Time                 `json:"observedAt"`
	ErrorCode              string                    `json:"errorCode"`
	AuthenticationFailures int                       `json:"authenticationFailures,omitempty"`
}

// 回执校验只读取原请求的状态，以及是否发布了源码或元数据。
type receiptRequestFields struct {
	Status   archiveapi.CollectionResultStatus `json:"collectionStatus"`
	Source   *struct{}                         `json:"source"`
	Metadata *archiveapi.Metadata              `json:"metadata"`
}

// 未收录的作品在请求无元数据时只生成回执。只有发布了源码才核对版本、提交和缺件。
func checkReceipt(receipt archiveapi.Receipt, saved settlement, request receiptRequestFields) error {
	mismatch := func(reason string) error {
		return &archiveapi.Error{Kind: archiveapi.Conflict, Code: "PUBLICATION_RECEIPT_MISMATCH",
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
	client := s.collector.Scratch
	client.ObservePause = func(at time.Time) { cancel(&scratch.RetryAfterError{ResumeAt: at}) }
	ctx = withDiscussionSource(ctx, client)
	err := s.replayPublication(ctx, run, id, endPublish)
	var pause *scratch.RetryAfterError
	if errors.As(context.Cause(ctx), &pause) && !errors.Is(err, pause) {
		return errors.Join(pause, err)
	}
	return err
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
	var original receiptRequestFields
	reject := func(code string) error {
		endPublish()
		if settleStart.IsZero() {
			settleStart = time.Now()
		}
		var relatedJSON any
		if _, ok := ctx.Value(discussionKey{}).(discussionCollector); ok && isPublicMetadata(original.Metadata) {
			report := executorapi.RelatedCollectionReport{
				Author: executorapi.AuthorCollectionReport{Avatar: "not_attempted", Save: "not_attempted"},
				Comments: executorapi.CommentCollectionReport{Failures: []executorapi.CommentCollectionFailure{
					{Stage: "publication", Reason: "project_unconfirmed"},
				}},
			}
			raw, err := json.Marshal(report)
			if err != nil {
				return err
			}
			relatedJSON = string(raw)
		}
		return s.pg.settleUpdate(ctx, run, id, settleStart, `UPDATE sync.collection_run_results SET status='failed',finished_at=now(),retry_after=NULL,error_code=$3,publication_id=$4,repo_id=$5,related_collection=$6
 WHERE run_id=$1 AND project_id=$2 AND status IN ('pending','collecting')`, run, id, code, publicationID, repo, relatedJSON)
	}
	if !publicationID.Valid {
		return reject("LEGACY_PUBLICATION_PLAN")
	}
	var saved settlement
	if err := json.Unmarshal(local, &saved); err != nil {
		return reject("INVALID_PUBLICATION_PLAN")
	}
	if err := json.Unmarshal(body, &original); err != nil {
		return reject("INVALID_PUBLICATION_PLAN")
	}
	key := publicationID.String
	publish := func() (archiveapi.Receipt, error) {
		defer archiveTimer(ctx, "catalog_publish")()
		return s.catalog.Publish(ctx, id, key, body)
	}
	receipt, err := publish()
	if archiveapi.NeedsObjects(err) {
		repaired, repairErr := s.repairObjects(ctx, scratch.RequestKey{Run: run, Project: id}, body)
		if repairErr != nil {
			err = repairErr
		} else if !repaired {
			return reject(archiveapi.Code(err))
		} else {
			receipt, err = publish()
		}
	}
	endPublish()
	settleStart = time.Now()
	if err != nil {
		if errors.Is(err, archiveapi.Authentication) {
			return s.recordPublicationAuthenticationFailure(ctx, run, id, key, err)
		}
		if errors.Is(err, archiveapi.Permission) || errors.Is(err, archiveapi.Conflict) {
			return reject(taskCode(err, "TASK_REJECTED"))
		}
		return err
	}
	if receipt.ProjectID != id || receipt.PublicationID != key || receipt.RepoID != repo || receipt.Status != original.Status {
		return reject("PUBLICATION_RECEIPT_MISMATCH")
	}
	if err := checkReceipt(receipt, saved, original); err != nil {
		return reject(archiveapi.Code(err))
	}
	if receipt.MissingAssets != nil && len(receipt.MissingAssets) > 0 {
		saved.Missing = receipt.MissingAssets
	}
	if saved.Missing == nil {
		saved.Missing = []archiveapi.MissingAsset{}
	}
	missing, err := json.Marshal(saved.Missing)
	if err != nil {
		return err
	}
	fixedReceipt, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	var relatedJSON any
	if discussion, ok := ctx.Value(discussionKey{}).(discussionCollector); ok && isPublicMetadata(original.Metadata) {
		requestKey := scratch.RequestKey{Run: run, Project: id}
		report := discussion.collect(scratch.WithMeasure(ctx, measure), requestKey, original.Metadata)
		raw, err := json.Marshal(report)
		if err != nil {
			return err
		}
		relatedJSON = string(raw)
		// 作品回执已核验，即使补采耗尽预算，也要单独留出时间写回结算结果。
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		settleStart = time.Now()
	}
	tx, err := s.pg.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE sync.collection_run_results SET status=$3,observation_id=$4,version_id=$5,repo_id=$6,commit_id=$7,
 missing_asset_count=$8,missing_assets=$9,finished_at=now(),error_code=nullif($10,''),publication_id=$11,receipt_json=$12,related_collection=$13
 WHERE run_id=$1 AND project_id=$2 AND status IN ('pending','collecting')`, run, id, receipt.Status, receipt.ObservationID, receipt.VersionID, repo, receipt.CommitID, len(saved.Missing), string(missing), saved.ErrorCode, key, string(fixedReceipt), relatedJSON)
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
	return commitStats(ctx, tx, run, id, &settleElapsed)
}

// The existing local settlement JSON keeps the authentication count across restarts.
// Counting the failure and settling the last attempt are atomic.
func (s *Worker) recordPublicationAuthenticationFailure(ctx context.Context, run uuid.UUID, id int64, key string, cause error) error {
	return s.pg.settleUpdate(ctx, run, id, time.Now(), `WITH counted AS (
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
