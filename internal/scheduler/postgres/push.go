package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

var errPushDuplicate = errors.New("重复上报同一终态")
var ErrPushConflict = errors.New("push report conflicts with a previous terminal state")

type pushResult struct {
	digest  string
	value   api.PushResponse
	created time.Time
}

func (c *Core) Push(ctx context.Context, identity api.PullIdentity, key string, request api.PushRequest) (api.PushResponse, error) {
	if err := identity.Validate(); err != nil {
		return api.PushResponse{}, err
	}
	if key == "" || request.Validate() != nil {
		return api.PushResponse{}, errors.New("invalid push request")
	}
	raw, _ := json.Marshal(request)
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	idem := identity.ExecutorID + "\x00" + identity.SessionID + "\x00" + key
	c.pushMu.Lock()
	if old, ok := c.pushIdem[idem]; ok {
		c.pushMu.Unlock()
		if old.digest != digest {
			return api.PushResponse{}, scheduler.ErrPullIdempotencyReuse
		}
		return old.value, nil
	}
	c.pushMu.Unlock()
	response := api.PushResponse{}
	transient := false
	for _, report := range request.Reports {
		r := api.PushItemResult{ItemID: report.ItemID, State: report.State}
		duplicate, err := c.pushOne(ctx, identity, report)
		if err != nil {
			if !errors.Is(err, ErrStaleReport) && !errors.Is(err, sql.ErrNoRows) && !errors.Is(err, ErrInvalidReport) && !errors.Is(err, ErrPushConflict) {
				transient = true
			}
			r.Code = pushCode(err)
			response.Rejected = append(response.Rejected, r)
		} else if duplicate {
			response.Duplicate = append(response.Duplicate, r)
		} else {
			response.Accepted = append(response.Accepted, r)
		}
	}
	if !transient {
		c.pushMu.Lock()
		c.pushIdem[idem] = pushResult{digest: digest, value: response, created: time.Now()}
		c.pushMu.Unlock()
	}
	return response, nil
}

func pushCode(err error) string {
	switch {
	case errors.Is(err, ErrPushConflict):
		return "REPORT_CONFLICT"
	case errors.Is(err, ErrStaleReport):
		return "LEASE_MISMATCH"
	case errors.Is(err, sql.ErrNoRows):
		return "ITEM_NOT_FOUND"
	default:
		return "INVALID_REPORT"
	}
}

// pushOne 在任务行内完成租约校验、结果写入和状态变更。
func (c *Core) pushOne(ctx context.Context, identity api.PullIdentity, report api.PushReport) (bool, error) {
	if strings.TrimSpace(report.ItemID) == "" {
		return false, ErrInvalidReport
	}
	if err := report.Validate(); err != nil {
		return false, ErrInvalidReport
	}
	var status api.TaskStatus
	var lease, owner, session, prior string
	var seq int64
	err := c.db.QueryRowContext(ctx, `SELECT status,coalesce(lease_id::text,''),coalesce(executor_id,''),coalesce(session_id,''),coalesce(push_state,''),last_report_seq FROM scheduler.tasks WHERE id=$1`, report.ItemID).Scan(&status, &lease, &owner, &session, &prior, &seq)
	if err != nil {
		return false, err
	}
	if prior != "" {
		if prior == string(report.State) {
			return true, nil
		}
		return false, ErrPushConflict
	}
	if lease != report.LeaseID || owner != identity.ExecutorID || session != identity.SessionID || (status != api.TaskLeased && status != api.TaskRunning) {
		return false, ErrStaleReport
	}
	next := seq + 1
	if next <= seq {
		return false, ErrStaleReport
	}
	usage, _ := json.Marshal(report.ActualUsage)
	terminal := report.State == api.PushSucceeded || report.State == api.PushPermanentFailed || report.State == api.PushCancelled
	nextStatus := status
	switch report.State {
	case api.PushSucceeded:
		nextStatus = api.TaskSucceeded
	case api.PushPermanentFailed:
		nextStatus = api.TaskFailed
	case api.PushCancelled:
		nextStatus = api.TaskCancelled
	case api.PushRetryableFailed:
		nextStatus = api.TaskQueued
	}
	var finished any
	if terminal {
		finished = time.Now()
	}
	_, err = c.db.ExecContext(ctx, `UPDATE scheduler.tasks SET status=$2,last_report_seq=$3,actual_usage=$4::jsonb,duration_ms=$5,result=$6::jsonb,result_ref=NULLIF($7,''),error_code=NULLIF($8,''),error_message=NULLIF($9,''),push_state=$10,finished_at=$11,retry_at=$12,executor_id=CASE WHEN $13 THEN NULL ELSE executor_id END,lease_expires_at=CASE WHEN $13 THEN NULL ELSE lease_expires_at END,retry_count=retry_count+CASE WHEN $14 THEN 1 ELSE 0 END,updated_at=statement_timestamp() WHERE id=$1 AND push_state IS NULL`, report.ItemID, nextStatus, next, string(usage), report.DurationMS, nullableJSON(report.Result), report.ResultRef, report.ErrorCode, report.ErrorMessage, string(report.State), finished, report.RetryAt, terminal, report.State == api.PushRetryableFailed)
	return false, err
}
