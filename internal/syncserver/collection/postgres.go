package collection

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/archiveerr"
	"github.com/goplus/rescratch/model"
	"github.com/lib/pq"
)

type Postgres struct {
	DB *sql.DB
	// RetryBackoff 是任务级失败后的重试间隔，按尝试次数成倍累加。零表示立即重试。
	RetryBackoff time.Duration
}

const (
	maxAuthenticationAttempts = 3
	maxTaskAttempts           = 3
	maxNoProgressAttempts     = 3
	noProgressWindow          = "10 minutes 45 seconds"
	// retryBackoff 是任务级失败的起步重试间隔，按尝试次数成倍累加。
	retryBackoff = 5 * time.Second
)

// settleTaskFailure 把单个作品的失败结算到该作品，轮次继续处理其他作品。
// 可重试的失败在预算内退回 pending；明确拒绝和预算耗尽结算为终态。
// 上下文取消和其他未知错误原样返回，由调用方中止整轮。
func (p Postgres) settleTaskFailure(ctx context.Context, run uuid.UUID, id int64, err error) error {
	switch {
	case errors.Is(err, archiveerr.Authentication), errors.Is(err, archiveerr.Permission):
		return p.settleAccessError(ctx, run, id, err)
	case errors.Is(err, archiveerr.Transient):
		return p.retryTask(ctx, run, id, taskCode(err, "TRANSIENT_FAILURE"))
	case errors.Is(err, archiveerr.Conflict):
		return p.failTask(ctx, run, id, taskCode(err, "TASK_REJECTED"))
	}
	return err
}

func taskCode(err error, fallback string) string {
	if code := archiveerr.Code(err); code != "" {
		return code
	}
	return fallback
}

// retryTask 按领取次数决定退回 pending 还是结算失败。已有发布计划的任务保留原编号
// 继续重放，不因重试次数结算失败；退回收 pending 时按尝试次数延后重领。
func (p Postgres) retryTask(ctx context.Context, run uuid.UUID, id int64, code string) error {
	if _, err := p.DB.ExecContext(ctx, `UPDATE sync.collection_run_results r SET status='pending',
 retry_after=now() + ($3::int * r.attempt_count) * interval '1 second'
 WHERE r.run_id=$1 AND r.project_id=$2 AND r.status IN ('pending','collecting')
  AND EXISTS (SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=r.run_id AND p.project_id=r.project_id)`,
		run, id, p.backoffSeconds()); err != nil {
		return err
	}
	_, err := p.DB.ExecContext(ctx, `UPDATE sync.collection_run_results r
 SET status=CASE WHEN r.attempt_count < $4 THEN 'pending' ELSE 'failed' END,
     retry_after=CASE WHEN r.attempt_count < $4
       THEN now() + ($5::int * r.attempt_count) * interval '1 second' ELSE NULL END,
     finished_at=CASE WHEN r.attempt_count < $4 THEN NULL ELSE now() END,
     error_code=CASE WHEN r.attempt_count < $4 THEN NULL ELSE $3 END
 WHERE r.run_id=$1 AND r.project_id=$2 AND r.status IN ('pending','collecting')
  AND NOT EXISTS (SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=r.run_id AND p.project_id=r.project_id)`,
		run, id, code, maxTaskAttempts, p.backoffSeconds())
	return err
}

func (p Postgres) backoffSeconds() int {
	seconds := int(p.RetryBackoff / time.Second)
	if seconds < 0 {
		return 0
	}
	return seconds
}

func (p Postgres) failTask(ctx context.Context, run uuid.UUID, id int64, code string) error {
	_, err := p.DB.ExecContext(ctx, `UPDATE sync.collection_run_results SET status='failed',finished_at=now(),error_code=$3
 WHERE run_id=$1 AND project_id=$2 AND status IN ('pending','collecting')`, run, id, code)
	return err
}

// Before a publication plan exists, the task's claim count bounds authentication retries.
func (p Postgres) settleAccessError(ctx context.Context, run uuid.UUID, id int64, err error) error {
	auth := errors.Is(err, archiveerr.Authentication)
	if !auth && !errors.Is(err, archiveerr.Permission) {
		return err
	}
	result, updateErr := p.DB.ExecContext(ctx, `UPDATE sync.collection_run_results r SET status='failed',finished_at=now(),error_code=$3
 WHERE run_id=$1 AND project_id=$2 AND status IN ('pending','collecting')
 AND (NOT $4::boolean OR (attempt_count >= $5 AND NOT EXISTS (
 SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=r.run_id AND p.project_id=r.project_id)))`,
		run, id, archiveerr.Code(err), auth, maxAuthenticationAttempts)
	if updateErr != nil || !auth {
		return updateErr
	}
	updated, updateErr := result.RowsAffected()
	if updateErr != nil {
		return updateErr
	}
	if updated > 0 {
		return nil
	}
	// 认证失败预算未用尽时退回 pending，按尝试次数延后重领。
	_, updateErr = p.DB.ExecContext(ctx, `UPDATE sync.collection_run_results SET status='pending',phase=NULL,
 retry_after=now() + ($3::int * attempt_count) * interval '1 second'
 WHERE run_id=$1 AND project_id=$2 AND status IN ('pending','collecting')`, run, id, p.backoffSeconds())
	return updateErr
}

func (p Postgres) Claim(ctx context.Context, run uuid.UUID, limit int) ([]ProjectTask, error) {
	rows, err := p.DB.QueryContext(ctx, `
		UPDATE sync.collection_run_results
		SET status='collecting', phase='checking', attempt_count=attempt_count+1, started_at=coalesce(started_at,NOW())
		WHERE (run_id,project_id) IN (
			SELECT r.run_id,r.project_id FROM sync.collection_run_results r
			JOIN sync.collection_runs c USING (run_id)
			WHERE r.run_id=$1 AND r.status='pending' AND c.status='running'
			    AND (r.retry_after IS NULL OR r.retry_after <= now())
			    AND NOT EXISTS (SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=r.run_id AND p.project_id=r.project_id)
			ORDER BY r.project_id LIMIT $2 FOR UPDATE OF r SKIP LOCKED
		)
		RETURNING project_id`, run, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []ProjectTask
	for rows.Next() {
		var task ProjectTask
		if err := rows.Scan(&task.ProjectID); err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

func (p Postgres) Statuses(ctx context.Context, run uuid.UUID, projects []int64) (map[int64]model.CollectionResultStatus, error) {
	rows, err := p.DB.QueryContext(ctx, `
		SELECT project_id,status FROM sync.collection_run_results
		WHERE run_id=$1 AND project_id=ANY($2::bigint[])`, run, pq.Array(projects))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	statuses := make(map[int64]model.CollectionResultStatus, len(projects))
	for rows.Next() {
		var project int64
		var status model.CollectionResultStatus
		if err := rows.Scan(&project, &status); err != nil {
			return nil, err
		}
		statuses[project] = status
	}
	return statuses, rows.Err()
}

func (p Postgres) Audit(ctx context.Context, a model.RequestAttempt) error {
	_, err := p.DB.ExecContext(ctx, `
		INSERT INTO sync.request_attempts (run_id,project_id,endpoint_kind,target_identifier,requested_at,
			first_byte_ms,duration_ms,http_status,response_bytes,retry_number,error_code,cache_status,succeeded)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, a.RunID, a.ProjectID, a.EndpointKind, a.TargetIdentifier,
		a.RequestedAt, a.FirstByteMS, a.DurationMS, a.HTTPStatus, a.ResponseBytes, a.RetryNumber, a.ErrorCode, a.CacheStatus, a.Succeeded)
	return err
}

func (p Postgres) RecordThrottle(ctx context.Context, run uuid.UUID, event model.ControlEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = p.DB.ExecContext(ctx, `
		UPDATE sync.collection_runs
		SET throttle_count=throttle_count+1, control_events=control_events || jsonb_build_array($2::jsonb)
		WHERE run_id=$1`, run, string(data))
	return err
}

func (p Postgres) recordPause(ctx context.Context, run uuid.UUID, resumeAt time.Time) error {
	resumeAt = resumeAt.UTC()
	data, err := json.Marshal(model.ControlEvent{
		At: time.Now().UTC(), Action: model.ControlActionPause, Reason: "UPSTREAM_RETRY_AFTER", ResumeAt: &resumeAt,
	})
	if err != nil {
		return err
	}
	_, err = p.DB.ExecContext(ctx, `
		UPDATE sync.collection_runs
		SET pause_count=pause_count+1, control_events=control_events || jsonb_build_array($2::jsonb)
		WHERE run_id=$1`, run, string(data))
	return err
}

func (p Postgres) Finish(ctx context.Context, run uuid.UUID) (bool, error) {
	result, err := p.DB.ExecContext(ctx, `
		UPDATE sync.collection_runs SET status='succeeded',finished_at=$2
		WHERE run_id=$1 AND status='running' AND NOT EXISTS (
			SELECT 1 FROM sync.collection_run_results WHERE run_id=$1 AND status IN ('pending','collecting')
		)`, run, time.Now().UTC())
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}
