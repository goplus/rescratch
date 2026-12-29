package collect

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/executor/upstream"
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
	if err == nil || ctx.Err() != nil {
		return ctx.Err()
	}
	// 上游临时故障按任务级重试，预算用尽后保留上游码作为终态原因。
	var upstream *upstream.Failure
	if errors.As(err, &upstream) {
		return p.retryTask(ctx, run, id, upstream.Code, strings.TrimPrefix(upstream.Code, "UPSTREAM_"))
	}
	if errors.Is(err, errProjectBudgetExceeded) {
		return p.settleBudget(ctx, run, id)
	}
	var response interface{ HTTPStatus() int }
	switch {
	case errors.Is(err, archiveapi.Authentication):
		return p.retryTask(ctx, run, id, taskCode(err, "UNAUTHENTICATED"), "")
	case errors.Is(err, archiveapi.Permission):
		return p.failTask(ctx, run, id, taskCode(err, "PERMISSION_DENIED"))
	case errors.Is(err, archiveapi.Conflict):
		return p.failTask(ctx, run, id, taskCode(err, "TASK_REJECTED"))
	case errors.Is(err, archiveapi.Transient):
		return p.retryTask(ctx, run, id, "ARCHIVE_UNAVAILABLE", archiveFailureReason(err))
	case errors.As(err, &response):
		code := fmt.Sprintf("ARCHIVE_HTTP_%d", response.HTTPStatus())
		switch response.HTTPStatus() {
		case http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
			return p.failTask(ctx, run, id, code)
		}
		// 未约定的 HTTP 响应只影响当前作品，发布结果未知时保留固定计划。
		return p.retryTask(ctx, run, id, code, "")
	}
	return err
}

func taskCode(err error, fallback string) string {
	if code := archiveapi.Code(err); code != "" {
		return code
	}
	return fallback
}

// 任务结果保存故障类别，传输错误可能含有请求地址或响应正文。
func archiveFailureReason(err error) string {
	var response interface{ HTTPStatus() int }
	var network net.Error
	switch {
	case errors.As(err, &response):
		return fmt.Sprintf("HTTP_%d", response.HTTPStatus())
	case errors.As(err, &network):
		if network.Timeout() {
			return "TIMEOUT"
		}
		return "CONNECTION_ERROR"
	case errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, io.EOF):
		return "INCOMPLETE_RESPONSE"
	}
	return taskCode(err, "ARCHIVE_ERROR")
}

// 发布结果未知时保留固定计划，其他任务按领取次数决定重试或结算。
func (p Postgres) retryTask(ctx context.Context, run uuid.UUID, id int64, code, reason string) error {
	return p.settleUpdate(ctx, run, id, time.Now(), `WITH decision AS (
 SELECT attempt_count < $4 OR EXISTS (
   SELECT 1 FROM sync.sync_commit_plans WHERE run_id=$1 AND project_id=$2) AS retry
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2)
 UPDATE sync.collection_run_results r
 SET status=CASE WHEN retry THEN 'pending' ELSE 'failed' END,
     phase=CASE WHEN retry THEN NULL ELSE phase END,
     retry_since=CASE WHEN retry THEN now() END,
     retry_after=CASE WHEN retry THEN now() + $5::double precision * r.attempt_count * interval '1 second' END,
     finished_at=CASE WHEN NOT retry THEN now() END,
     error_code=CASE WHEN NOT retry THEN $3 END,
     last_failure_reason=CASE WHEN NOT retry THEN nullif($6,'') END
 FROM decision WHERE r.run_id=$1 AND r.project_id=$2 AND r.status IN ('pending','collecting')`,
		run, id, code, maxTaskAttempts, p.RetryBackoff.Seconds(), reason)
}

func (p Postgres) failTask(ctx context.Context, run uuid.UUID, id int64, code string) error {
	return p.settleUpdate(ctx, run, id, time.Now(), `UPDATE sync.collection_run_results SET status='failed',finished_at=now(),retry_after=NULL,error_code=$3
 WHERE run_id=$1 AND project_id=$2 AND status IN ('pending','collecting')`, run, id, code)
}

// settleBudget 结算超出单作品时间预算的任务。
// 已保存发布计划的作品保留计划，按原有发布编号等待重放；其余作品结算为终态，
// 不占用后续重试预算。
func (p Postgres) settleBudget(ctx context.Context, run uuid.UUID, id int64) error {
	return p.settleUpdate(ctx, run, id, time.Now(), `WITH planned AS (
 SELECT EXISTS (SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=$1 AND p.project_id=$2) AS has_plan)
 UPDATE sync.collection_run_results r
 SET status=CASE WHEN planned.has_plan THEN 'pending' ELSE 'failed' END,
     phase=CASE WHEN planned.has_plan THEN NULL ELSE r.phase END,
     retry_since=CASE WHEN planned.has_plan THEN now() END,
     retry_after=CASE WHEN planned.has_plan
       THEN now() + $3::double precision * greatest(r.attempt_count,1) * interval '1 second' END,
     finished_at=CASE WHEN planned.has_plan THEN NULL ELSE now() END,
     error_code=CASE WHEN planned.has_plan THEN NULL ELSE 'COLLECTION_BUDGET_EXCEEDED' END,
     last_failure_reason=CASE WHEN planned.has_plan THEN NULL ELSE 'PROJECT_BUDGET_EXCEEDED' END
 FROM planned
 WHERE r.run_id=$1 AND r.project_id=$2 AND r.status IN ('pending','collecting')`,
		run, id, p.RetryBackoff.Seconds())
}

// releaseChecking 把本轮中止时仍停在检查阶段的作品退回可重领状态。
// 已进入采集的作品沿用 #60 的恢复流程，已有发布计划的作品等待重放。
func (p Postgres) releaseChecking(ctx context.Context, run uuid.UUID, claimed map[int64]*stageStats, cancelledAt time.Time) error {
	if len(claimed) == 0 {
		return nil
	}
	ids := make([]int64, 0, len(claimed))
	for id := range claimed {
		ids = append(ids, id)
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `UPDATE sync.collection_run_results r
 SET status='pending', phase=NULL,retry_since=NULL,retry_after=now()+$3::double precision * greatest(r.attempt_count,1) * interval '1 second'
 WHERE r.run_id=$1 AND r.project_id=ANY($2::bigint[]) AND r.status='collecting' AND r.phase='checking'
 AND NOT EXISTS(SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=r.run_id AND p.project_id=r.project_id)
 RETURNING project_id`, run, pq.Array(ids), p.RetryBackoff.Seconds())
	if err != nil {
		return err
	}
	defer rows.Close()
	var released []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return err
		}
		released = append(released, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, id := range released {
		stats := claimed[id]
		stats.finishQueue(cancelledAt)
		if err := writeStageStats(ctx, tx, run, id, stats.delta); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (p Postgres) Claim(ctx context.Context, run uuid.UUID, limit int) ([]ProjectTask, error) {
	// 读完整批编号后再提交，避免取消查询时留下无法回收的已领取作品。
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `
		UPDATE sync.collection_run_results
		SET status='collecting', phase='checking', phase_updated_at=now(), `+claimRetryStats+`,
		    attempt_count=attempt_count+1, started_at=coalesce(started_at,NOW())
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
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return tasks, nil
}

func (p Postgres) Statuses(ctx context.Context, run uuid.UUID, projects []int64) (map[int64]archiveapi.CollectionResultStatus, error) {
	rows, err := p.DB.QueryContext(ctx, `
		SELECT project_id,status FROM sync.collection_run_results
		WHERE run_id=$1 AND project_id=ANY($2::bigint[])`, run, pq.Array(projects))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	statuses := make(map[int64]archiveapi.CollectionResultStatus, len(projects))
	for rows.Next() {
		var project int64
		var status archiveapi.CollectionResultStatus
		if err := rows.Scan(&project, &status); err != nil {
			return nil, err
		}
		statuses[project] = status
	}
	return statuses, rows.Err()
}

func (p Postgres) Audit(ctx context.Context, a upstream.RequestAttempt) error {
	if stats, _ := ctx.Value(archiveTimingKey{}).(*archiveTiming); stats != nil {
		stats.add("upstream_request", time.Duration(a.DurationMS)*time.Millisecond)
		if a.FirstByteMS != nil {
			stats.add("first_byte", time.Duration(*a.FirstByteMS)*time.Millisecond)
		}
		defer archiveTimer(ctx, "request_audit")()
	}
	_, err := p.DB.ExecContext(ctx, `
		INSERT INTO sync.request_attempts (run_id,project_id,endpoint_kind,target_identifier,requested_at,
			first_byte_ms,duration_ms,http_status,response_bytes,retry_number,error_code,cache_status,succeeded)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, a.RunID, a.ProjectID, a.EndpointKind, a.TargetIdentifier,
		a.RequestedAt, a.FirstByteMS, a.DurationMS, a.HTTPStatus, a.ResponseBytes, a.RetryNumber, a.ErrorCode, a.CacheStatus, a.Succeeded)
	if m, _ := ctx.Value(meterKey{}).(*meter); err == nil && m != nil {
		m.requests.Add(1)
		if a.ResponseBytes != nil {
			m.download.Add(*a.ResponseBytes)
		}
	}
	return err
}

func (p Postgres) RecordThrottle(ctx context.Context, run uuid.UUID, event upstream.ControlEvent) error {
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
	data, err := json.Marshal(upstream.ControlEvent{
		At: time.Now().UTC(), Action: archiveapi.ControlActionPause, Reason: "UPSTREAM_RETRY_AFTER", ResumeAt: &resumeAt,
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
		UPDATE sync.collection_runs SET status='succeeded',finished_at=clock_timestamp()
		WHERE run_id=$1 AND status='running' AND NOT EXISTS (
			SELECT 1 FROM sync.collection_run_results WHERE run_id=$1 AND status IN ('pending','collecting')
		)`, run)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}
