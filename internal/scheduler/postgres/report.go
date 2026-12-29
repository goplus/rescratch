package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

var (
	ErrStaleReport   = errors.New("stale scheduler execution report")
	ErrInvalidReport = errors.New("invalid scheduler execution report")
)

// Report 接受当前会话主动推送的累计进度。可信适配器查询旧派发的最终回执走独立路径。
func (c *Core) Report(ctx context.Context, r api.ExecutionReport) error {
	return c.applyReport(ctx, r, false)
}

func terminal(state api.AttemptStatus) bool {
	return state == api.AttemptSucceeded || state == api.AttemptFailed || state == api.AttemptCancelled
}

func validateReport(r api.ExecutionReport) error {
	if validateID(r.DispatchID) != nil || r.SessionID == "" || r.LeaseID == "" || r.Sequence <= 0 ||
		!r.State.Reportable() ||
		(r.ErrorCode != "" && r.State != api.AttemptFailed && r.State != api.AttemptCancelled) ||
		r.ErrorCode == "DISPATCH_REJECTED" || (r.DurationMS != nil && *r.DurationMS < 0) ||
		r.ActualUsage.Validate() != nil || (r.RetryAt != nil && (r.State != api.AttemptFailed || r.RetryAt.IsZero())) ||
		(r.ErrorCode == "RATE_LIMITED" && (r.ScopeID == "" || r.RetryAt == nil)) ||
		(r.Result != nil && (!terminal(r.State) || !json.Valid(r.Result))) ||
		(r.ResultRef != "" && !terminal(r.State)) ||
		r.CheckpointVersion < 0 || (r.Checkpoint == nil) != (r.CheckpointVersion == 0) ||
		(r.Checkpoint != nil && (!json.Valid(r.Checkpoint) || bytes.Equal(bytes.TrimSpace(r.Checkpoint), []byte("null")))) {
		return ErrInvalidReport
	}
	return nil
}

// AcceptFinal 仅供受信的拉取端使用。绑定派发时记录的节点与地址，允许原节点重启后重送旧会话终态。
func (c *Core) AcceptFinal(ctx context.Context, executorID, endpoint string, r api.ExecutionReport) error {
	if executorID == "" || endpoint == "" || !terminal(r.State) {
		return ErrInvalidReport
	}
	return c.commitReport(ctx, r, true, &api.Target{ExecutorID: executorID, Endpoint: endpoint, SessionID: r.SessionID})
}

func (c *Core) applyReport(ctx context.Context, r api.ExecutionReport, reconciled bool) error {
	return c.commitReport(ctx, r, reconciled, nil)
}

func (c *Core) commitReport(ctx context.Context, r api.ExecutionReport, reconciled bool, source *api.Target) error {
	if err := validateReport(r); err != nil {
		return err
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	state, err := c.lockState(ctx, tx)
	if err != nil {
		return err
	}
	v, err := readDispatch(tx.QueryRowContext(ctx, selectDispatch+` FOR NO KEY UPDATE OF t,a`, r.DispatchID))
	if err != nil {
		return err
	}
	d := v.Dispatch
	if source != nil && (v.Target.ExecutorID != source.ExecutorID || api.EndpointKey(v.Target.Endpoint) != api.EndpointKey(source.Endpoint)) {
		return ErrStaleReport
	}
	if r.SessionID != v.Target.SessionID || r.LeaseID != d.LeaseID || (reconciled && !terminal(r.State)) {
		return ErrStaleReport
	}
	if v.settled {
		// 可能上轮已提交，但确认响应丢失。只允许相同终态和序号再次确认，不重复释放预留或计费。
		if !reconciled {
			return ErrStaleReport
		}
		var same bool
		if err = tx.QueryRowContext(ctx, `SELECT last_report_seq=$2 AND status=$3
          FROM scheduler.task_attempts WHERE id=$1`, d.AttemptID, r.Sequence, r.State).Scan(&same); err != nil {
			return err
		}
		if !same {
			return ErrStaleReport
		}
		return nil
	}
	if err = lockResources(ctx, tx, v.group, v.Target.ExecutorID, d.ResourcePoolIDs); err != nil {
		return err
	}
	previous, err := reportBaseline(ctx, tx, d, r, reconciled)
	if err != nil {
		return err
	}
	if r.RetryAt != nil {
		var limit time.Time
		if err = tx.QueryRowContext(ctx, `SELECT clock_timestamp()+interval '1 hour'`).Scan(&limit); err != nil {
			return err
		}
		if r.RetryAt.After(limit) {
			r.RetryAt = &limit
		}
	}
	if err = advanceWindows(ctx, tx); err != nil {
		return err
	}
	if err = chargePools(ctx, tx, v, previous, r); err != nil {
		return err
	}
	if err = saveReport(ctx, tx, d, r, c.policy.LeaseTTL); err != nil {
		return err
	}

	e := event{
		task: d.TaskID, attempt: d.AttemptID, executor: v.Target.ExecutorID,
		kind: "attempt_" + string(r.State), status: api.TaskRunning,
		detail: map[string]any{"dispatch_id": r.DispatchID, "sequence": r.Sequence, "error_code": r.ErrorCode,
			"actual_usage": r.ActualUsage, "duration_ms": r.DurationMS, "retry_at": r.RetryAt, "reconciled": reconciled},
	}
	if r.State == api.AttemptAccepted {
		e.status = api.TaskLeased
	}
	if terminal(r.State) {
		if err = c.finish(ctx, tx, state, v, r, &e); err != nil {
			return err
		}
	}
	var retryAt *time.Time
	if e.status == api.TaskQueued {
		retryAt = r.RetryAt
	}
	if err = requireRelease(tx.ExecContext(ctx, `UPDATE scheduler.tasks SET status=$2,retry_at=$3,updated_at=clock_timestamp()
        WHERE id=$1 AND status IN ('leased','running')`, d.TaskID, e.status, retryAt)); err != nil {
		return err
	}
	// 执行回报可能先于 Dispatch 的应答抵达，也能证明远端已受理。
	if _, err = tx.ExecContext(ctx, `UPDATE scheduler.events SET published_at=clock_timestamp()
        WHERE task_id=$1 AND attempt_id=$2 AND event_type='attempt_dispatched' AND published_at IS NULL`, d.TaskID, d.AttemptID); err != nil {
		return err
	}
	if err = appendEvent(ctx, tx, e); err != nil {
		return err
	}
	return tx.Commit()
}

// 在派发身份与当前节点均已锁定后检查累计读数，拒绝回退或覆盖已结算尝试。
func reportBaseline(ctx context.Context, tx *sql.Tx, d api.Dispatch, r api.ExecutionReport, reconciled bool) (api.ResourceVector, error) {
	var raw []byte
	var duration *int64
	var valid bool
	err := tx.QueryRowContext(ctx, `SELECT actual_usage,duration_ms,
        settled_at IS NULL AND last_report_seq<$2 AND (a.status<>'running' OR $3<>'accepted')
        AND ($4 OR (e.session_id IS NOT DISTINCT FROM $5 AND COALESCE(a.lease_expires_at>statement_timestamp(),false)))
        AND ($6::bigint=0 OR checkpoint_version<$6 OR (checkpoint_version=$6 AND checkpoint=$7::jsonb))
        FROM scheduler.task_attempts a JOIN scheduler.executors e ON a.executor_id=e.id WHERE a.id=$1`,
		d.AttemptID, r.Sequence, r.State, reconciled, r.SessionID, r.CheckpointVersion, nullableJSON(r.Checkpoint)).Scan(&raw, &duration, &valid)
	if err != nil {
		return nil, err
	}
	if !valid || (duration != nil && (r.DurationMS == nil || *r.DurationMS < *duration)) {
		return nil, ErrStaleReport
	}
	var previous api.ResourceVector
	if err = json.Unmarshal(raw, &previous); err != nil {
		return nil, err
	}
	for key, n := range previous {
		if next, ok := r.ActualUsage[key]; !ok || next < n {
			return nil, ErrStaleReport
		}
	}
	return previous, nil
}

func nullableJSON(raw json.RawMessage) any {
	if raw == nil {
		return nil
	}
	return string(raw)
}

func saveReport(ctx context.Context, tx *sql.Tx, d api.Dispatch, r api.ExecutionReport, ttl time.Duration) error {
	usage, err := json.Marshal(r.ActualUsage)
	if err != nil {
		return err
	}
	return requireRelease(tx.ExecContext(ctx, `UPDATE scheduler.task_attempts SET
        status=$2,last_report_seq=$3,actual_usage=COALESCE(NULLIF($4::jsonb,'null'::jsonb),'{}'),duration_ms=$5,
        checkpoint=COALESCE($6::jsonb,checkpoint),checkpoint_version=GREATEST(checkpoint_version,$7),
        result=$8,error_code=NULLIF($9,''),error_message=NULLIF($10,''),
        started_at=CASE WHEN $2='running' THEN COALESCE(started_at,statement_timestamp()) ELSE started_at END,
        finished_at=CASE WHEN $11 THEN statement_timestamp() END,
        settled_at=CASE WHEN $11 THEN statement_timestamp() END,
        lease_expires_at=CASE WHEN $11 THEN lease_expires_at ELSE statement_timestamp()+$12*interval '1 microsecond' END
        WHERE id=$1 AND settled_at IS NULL`, d.AttemptID, r.State, r.Sequence, string(usage), r.DurationMS,
		nullableJSON(r.Checkpoint), r.CheckpointVersion, nullableJSON(r.Result), r.ErrorCode, r.ErrorMessage, terminal(r.State), ttl.Microseconds()))
}

func (c *Core) finish(ctx context.Context, tx *sql.Tx, state scheduler.SchedulerState, v dispatchRecord, r api.ExecutionReport, e *event) error {
	// 缺测时沿用预留的公平费用，不伪造对外的实测值。
	charge := v.duration
	if r.DurationMS != nil {
		charge = *r.DurationMS
	}
	if err := requireRelease(tx.ExecContext(ctx, `UPDATE scheduler.scheduling_groups SET
        fairness_reserved_usage=fairness_reserved_usage-$2,fairness_settled_usage=LEAST(fairness_settled_usage::numeric+$3,9223372036854775807)::bigint,
        updated_at=clock_timestamp() WHERE id=$1 AND fairness_reserved_usage>=$2`, v.group, v.duration, charge)); err != nil {
		return err
	}
	if r.State == api.AttemptFailed && r.RetryAt != nil {
		var retry bool
		if err := tx.QueryRowContext(ctx, `SELECT count(*)<$2 FROM scheduler.task_attempts
            WHERE task_id=$1 AND error_code IS DISTINCT FROM 'DISPATCH_REJECTED'`, e.task, c.policy.MaxAttempts).Scan(&retry); err != nil {
			return err
		}
		if retry {
			e.status = api.TaskQueued
			return nil
		}
	}
	e.status = api.TaskStatus(r.State)
	e.kind = "task_" + string(r.State)
	usage, err := totalUsage(ctx, tx, e.task)
	if err != nil {
		return err
	}
	e.result = api.TaskResult{ActualUsage: usage, Facts: r.Result, ResultRef: r.ResultRef, ErrorCode: r.ErrorCode}
	if r.State == api.AttemptSucceeded {
		e.result.ActualDurationMS = r.DurationMS
		if v.resumed {
			return nil
		}
		t, err := (Store{DB: tx}).Task(ctx, e.task)
		if err != nil {
			return err
		}
		return calibrate(ctx, tx, state, t.Spec, r)
	}
	return nil
}

// 仅返回可精确表达的合计值。单次实测值仍保存在尝试行，合计溢出不能阻止释放预留。
func totalUsage(ctx context.Context, tx *sql.Tx, task string) (api.ResourceVector, error) {
	totals := make(api.ResourceVector)
	err := each(ctx, tx, `SELECT key,CASE WHEN sum(value::bigint)<=9223372036854775807 THEN sum(value::bigint)::bigint END FROM scheduler.task_attempts a,
        LATERAL jsonb_each_text(a.actual_usage) WHERE task_id=$1 AND settled_at IS NOT NULL GROUP BY key`, func(row scanner) error {
		var key string
		var value *int64
		if err := row.Scan(&key, &value); err != nil {
			return err
		}
		if value == nil {
			slog.WarnContext(ctx, "scheduler total usage exceeds int64", "task_id", task, "metric", key)
			return nil
		}
		totals[key] = *value
		return nil
	}, task)
	return totals, err
}
