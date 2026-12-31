package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

var (
	ErrStaleReport   = errors.New("stale scheduler execution report")
	ErrInvalidReport = errors.New("invalid scheduler execution report")
)

func terminal(s api.AttemptStatus) bool {
	return s == api.AttemptSucceeded || s == api.AttemptFailed || s == api.AttemptCancelled
}
func validateReport(r api.ExecutionReport) error {
	if r.DispatchID == "" || r.LeaseID == "" || r.SessionID == "" || r.Sequence <= 0 || !r.State.Reportable() || (r.DurationMS != nil && *r.DurationMS < 0) || r.ActualUsage.Validate() != nil || (r.Result != nil && (!terminal(r.State) || !json.Valid(r.Result))) || (r.Checkpoint != nil && (!json.Valid(r.Checkpoint) || bytes.Equal(bytes.TrimSpace(r.Checkpoint), []byte("null")))) {
		return ErrInvalidReport
	}
	return nil
}

func (c *Core) Report(ctx context.Context, r api.ExecutionReport) error {
	if err := validateReport(r); err != nil {
		return err
	}
	return c.applyReport(ctx, r, "")
}
func (c *Core) applyReport(ctx context.Context, r api.ExecutionReport, executor string) error {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var status api.TaskStatus
	var lease, owner, session string
	var seq int64
	var retries int
	var prior string
	err = tx.QueryRowContext(ctx, `SELECT status,coalesce(lease_id::text,''),coalesce(executor_id,''),coalesce(session_id,''),last_report_seq,coalesce(push_state,''),retry_count FROM scheduler.tasks WHERE dispatch_id=$1 FOR UPDATE`, r.DispatchID).Scan(&status, &lease, &owner, &session, &seq, &prior, &retries)
	if err != nil {
		return err
	}
	if lease != r.LeaseID || session != r.SessionID || (executor != "" && owner != executor) {
		return ErrStaleReport
	}
	if prior != "" {
		return nil
	}
	if (status != api.TaskLeased && status != api.TaskRunning) || r.Sequence <= seq {
		return ErrStaleReport
	}
	next := status
	switch r.State {
	case api.AttemptAccepted:
		next = api.TaskLeased
	case api.AttemptRunning:
		next = api.TaskRunning
	case api.AttemptSucceeded:
		next = api.TaskSucceeded
	case api.AttemptFailed:
		next = api.TaskFailed
	case api.AttemptCancelled:
		next = api.TaskCancelled
	}
	terminalState := terminal(r.State)
	retry := r.State == api.AttemptFailed && r.RetryAt != nil
	if retry {
		if retries+1 < c.policy.MaxAttempts {
			next = api.TaskQueued
		} else {
			r.RetryAt = nil
			r.ErrorCode = "MAX_ATTEMPTS_EXCEEDED"
		}
	}
	usage, _ := json.Marshal(r.ActualUsage)
	res, err := tx.ExecContext(ctx, `UPDATE scheduler.tasks SET status=$2,last_report_seq=$3,actual_usage=$4::jsonb,duration_ms=$5,checkpoint=$6::jsonb,checkpoint_version=$7,result=$8::jsonb,result_ref=NULLIF($9,''),error_code=NULLIF($10,''),error_message=NULLIF($11,''),finished_at=CASE WHEN $12 AND $2<>'queued' THEN statement_timestamp() ELSE finished_at END,retry_at=$13,executor_id=CASE WHEN $12 THEN NULL ELSE executor_id END,lease_expires_at=CASE WHEN $12 THEN NULL ELSE lease_expires_at END,updated_at=statement_timestamp()  ,retry_count=retry_count+CASE WHEN $14 THEN 1 ELSE 0 END WHERE dispatch_id=$1 AND lease_expires_at>clock_timestamp()`, r.DispatchID, next, r.Sequence, string(usage), r.DurationMS, nullableJSON(r.Checkpoint), r.CheckpointVersion, nullableJSON(r.Result), r.ResultRef, r.ErrorCode, r.ErrorMessage, terminalState, r.RetryAt, retry)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return ErrStaleReport
	}
	err = tx.Commit()
	if err == nil && next == api.TaskQueued {
		c.noteQueued(1)
	}
	return err
}

func nullableJSON(raw json.RawMessage) any {
	if raw == nil {
		return nil
	}
	return string(raw)
}
func saveReport(context.Context, *sql.Tx, api.Dispatch, api.ExecutionReport, time.Duration, api.PushState) error {
	return nil
}
