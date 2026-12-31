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
var errLeaseExpired = errors.New("lease expired")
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
	idem := keyFor(identity, key)
	value, err, _ := c.pushes.Do(idem, func() (any, error) {
		return c.pushReports(ctx, identity, request, idem, digest)
	})
	if err != nil {
		return api.PushResponse{}, err
	}
	cached := value.(pushResult)
	if cached.digest != digest {
		return api.PushResponse{}, scheduler.ErrPullIdempotencyReuse
	}
	return cached.value, nil
}

func (c *Core) pushReports(ctx context.Context, identity api.PullIdentity, request api.PushRequest, idem, digest string) (pushResult, error) {
	c.idemMu.Lock()
	old, ok := c.pushIdem[idem]
	c.idemMu.Unlock()
	if ok && time.Since(old.created) < 10*time.Minute {
		return old, nil
	}
	response := api.PushResponse{}
	transient := false
	for _, report := range request.Reports {
		r := api.PushItemResult{ItemID: report.ItemID, State: report.State}
		duplicate, err := c.pushOne(ctx, identity, report)
		if err != nil {
			if !errors.Is(err, errLeaseExpired) && !errors.Is(err, ErrStaleReport) && !errors.Is(err, sql.ErrNoRows) && !errors.Is(err, ErrInvalidReport) && !errors.Is(err, ErrPushConflict) {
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
	record := pushResult{digest: digest, value: response, created: time.Now()}
	if !transient {
		c.idemMu.Lock()
		c.pushIdem[idem] = record
		c.idemMu.Unlock()
	}
	return record, nil
}

func pushCode(err error) string {
	switch {
	case errors.Is(err, errLeaseExpired):
		return "LEASE_EXPIRED"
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
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var status api.TaskStatus
	var lease, owner, session, prior string
	var seq int64
	var attempts int
	var expired bool
	err = tx.QueryRowContext(ctx, `SELECT status,coalesce(lease_id::text,''),coalesce(executor_id,''),coalesce(session_id,''),
        coalesce(push_state,''),last_report_seq,retry_count,coalesce(lease_expires_at<=clock_timestamp(),false)
        FROM scheduler.tasks WHERE id=$1 FOR UPDATE`, report.ItemID).Scan(&status, &lease, &owner, &session, &prior, &seq, &attempts, &expired)
	if err != nil {
		return false, err
	}
	if lease != report.LeaseID || owner != identity.ExecutorID || session != identity.SessionID {
		return false, ErrStaleReport
	}
	if prior != "" {
		if prior == string(report.State) {
			return true, nil
		}
		return false, ErrPushConflict
	}
	if expired {
		return false, errLeaseExpired
	}
	if status != api.TaskLeased && status != api.TaskRunning {
		return false, ErrStaleReport
	}
	next := seq + 1
	if next <= seq {
		return false, ErrStaleReport
	}
	usage, _ := json.Marshal(report.ActualUsage)
	retry := report.State == api.PushRetryableFailed
	nextStatus := api.TaskFailed
	switch report.State {
	case api.PushSucceeded:
		nextStatus = api.TaskSucceeded
	case api.PushCancelled:
		nextStatus = api.TaskCancelled
	case api.PushRetryableFailed:
		if attempts+1 < c.policy.MaxAttempts {
			nextStatus = api.TaskQueued
		} else {
			report.ErrorCode = "MAX_ATTEMPTS_EXCEEDED"
		}
	}
	if nextStatus != api.TaskQueued {
		report.RetryAt = nil
	}
	if (nextStatus == api.TaskFailed || nextStatus == api.TaskCancelled) && report.ErrorCode == "" {
		report.ErrorCode = string(report.State)
	}
	// 锁内再次按数据库时间校验。保留原租约身份以区分重复终态和其他租约。
	res, err := tx.ExecContext(ctx, `UPDATE scheduler.tasks SET status=$2,last_report_seq=$3,
        actual_usage=$4::jsonb,duration_ms=$5,result=$6::jsonb,result_ref=NULLIF($7,''),
        error_code=NULLIF($8,''),error_message=NULLIF($9,''),push_state=$10,
        finished_at=CASE WHEN $2<>'queued' THEN clock_timestamp() END,retry_at=$11,
        retry_count=retry_count+CASE WHEN $12 THEN 1 ELSE 0 END,updated_at=statement_timestamp()
        WHERE id=$1 AND push_state IS NULL AND status IN ('leased','running') AND lease_expires_at>clock_timestamp()`,
		report.ItemID, nextStatus, next, string(usage), report.DurationMS, nullableJSON(report.Result), report.ResultRef, report.ErrorCode, report.ErrorMessage, string(report.State), report.RetryAt, retry)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n != 1 {
		return false, errLeaseExpired
	}
	err = tx.Commit()
	if err == nil && nextStatus == api.TaskQueued {
		c.noteQueued(1)
	}
	return false, err
}

// 由维护循环定期回收，避免在每次请求时扫描整个缓存。
func (c *Core) pruneRequests(now time.Time) {
	c.idemMu.Lock()
	defer c.idemMu.Unlock()
	for key, v := range c.pullIdem {
		if now.Sub(v.created) >= 10*time.Minute {
			delete(c.pullIdem, key)
		}
	}
	for key, v := range c.pushIdem {
		if now.Sub(v.created) >= 10*time.Minute {
			delete(c.pushIdem, key)
		}
	}
}
