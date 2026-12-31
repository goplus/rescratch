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

// Push 按项目逐项结算。请求级幂等缓存只避免重复执行，项目级状态仍由数据库事务核验。
func (c *Core) Push(ctx context.Context, identity api.PullIdentity, key string, request api.PushRequest) (api.PushResponse, error) {
	if err := identity.Validate(); err != nil {
		return api.PushResponse{}, err
	}
	if key == "" || request.Validate() != nil {
		return api.PushResponse{}, errors.New("invalid push request")
	}
	raw, _ := json.Marshal(request)
	h := sha256.Sum256(raw)
	digest := hex.EncodeToString(h[:])
	idemKey := identity.ExecutorID + "\x00" + identity.SessionID + "\x00" + key
	c.pushMu.Lock()
	if c.pushIdem == nil {
		c.pushIdem = make(map[string]pushResult)
	}
	now := time.Now()
	for id, old := range c.pushIdem {
		if now.Sub(old.created) >= 10*time.Minute {
			delete(c.pushIdem, id)
		}
	}
	if old, ok := c.pushIdem[idemKey]; ok {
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
		result := api.PushItemResult{ItemID: report.ItemID, State: report.State}
		id, err := c.pushOne(ctx, identity, report)
		if err != nil {
			if !errors.Is(err, ErrStaleReport) && !errors.Is(err, sql.ErrNoRows) && !errors.Is(err, ErrInvalidReport) && !errors.Is(err, ErrPushConflict) {
				transient = true
			}
			result.Code = pushCode(err)
			response.Rejected = append(response.Rejected, result)
		} else if id {
			response.Duplicate = append(response.Duplicate, result)
		} else {
			response.Accepted = append(response.Accepted, result)
		}
	}
	c.pushMu.Lock()
	if !transient {
		c.pushIdem[idemKey] = pushResult{digest: digest, value: response, created: now}
	}
	c.pushMu.Unlock()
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

func (c *Core) pushOne(ctx context.Context, identity api.PullIdentity, report api.PushReport) (bool, error) {
	if strings.TrimSpace(report.ItemID) == "" {
		return false, ErrInvalidReport
	}
	// 先按租约定位历史尝试。即使下一次重试已领取，也能辨别旧租约的重复终态。
	var dispatchID, leaseID string
	var sequence int64
	err := c.db.QueryRowContext(ctx, `SELECT dispatch_id,lease_id,last_report_seq FROM scheduler.task_attempts
 WHERE task_id=$1 AND reservation_refs @> '{"pull":true}' ORDER BY (lease_id::text=$2) DESC,attempt_no DESC LIMIT 1`, report.ItemID, report.LeaseID).Scan(&dispatchID, &leaseID, &sequence)
	if err != nil {
		return false, err
	}
	if report.LeaseID != leaseID {
		return false, ErrStaleReport
	}
	state := api.AttemptSucceeded
	switch report.State {
	case api.PushRetryableFailed, api.PushPermanentFailed:
		state = api.AttemptFailed
	case api.PushCancelled:
		state = api.AttemptCancelled
	}
	// 在尝试行锁内核对领取身份与首次终态，防止并发上报覆盖结果。
	r := api.ExecutionReport{DispatchID: dispatchID, LeaseID: leaseID, SessionID: identity.SessionID, Sequence: sequence + 1, State: state, ActualUsage: report.ActualUsage, DurationMS: report.DurationMS, Result: report.Result, ErrorCode: report.ErrorCode, ErrorMessage: report.ErrorMessage, RetryAt: report.RetryAt}
	err = c.commitReports(ctx, []api.ExecutionReport{r}, identity.ExecutorID, report.State)
	if errors.Is(err, errPushDuplicate) {
		return true, nil
	}
	return false, err
}
