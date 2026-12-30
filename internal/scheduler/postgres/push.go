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
			if !errors.Is(err, ErrStaleReport) && !errors.Is(err, sql.ErrNoRows) && !errors.Is(err, ErrInvalidReport) {
				transient = true
			}
			result.Code = pushCode(err)
			response.Rejected = append(response.Rejected, result)
		} else if id {
			c.ready.Finish(report.ItemID)
			response.Duplicate = append(response.Duplicate, result)
		} else {
			c.ready.Finish(report.ItemID)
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
	row, err := c.db.QueryContext(ctx, `SELECT a.dispatch_id,a.lease_id,a.last_report_seq,a.status,t.status,a.executor_id,a.settled_at IS NOT NULL
 FROM scheduler.task_attempts a JOIN scheduler.tasks t ON t.id=a.task_id
 WHERE a.task_id=$1 ORDER BY a.attempt_no DESC LIMIT 1`, report.ItemID)
	if err != nil {
		return false, err
	}
	defer row.Close()
	if !row.Next() {
		return false, sql.ErrNoRows
	}
	var dispatchID, leaseID, attemptStatus, taskStatus, executorID string
	var settled bool
	var sequence int64
	if err := row.Scan(&dispatchID, &leaseID, &sequence, &attemptStatus, &taskStatus, &executorID, &settled); err != nil {
		return false, err
	}
	// 先释放查询连接，再进入报告结算事务，避免单条 Push 长时间占用连接。
	if err := row.Close(); err != nil {
		return false, err
	}
	if settled {
		return true, nil
	}
	if executorID != identity.ExecutorID || leaseID != report.LeaseID || taskStatus != string(api.TaskReady) && taskStatus != string(api.TaskLeased) && taskStatus != string(api.TaskRunning) {
		return false, ErrStaleReport
	}
	if attemptStatus == string(api.AttemptSucceeded) || attemptStatus == string(api.AttemptFailed) || attemptStatus == string(api.AttemptCancelled) {
		return true, nil
	}
	state := api.AttemptSucceeded
	switch report.State {
	case api.PushRetryableFailed, api.PushPermanentFailed:
		state = api.AttemptFailed
	case api.PushCancelled:
		state = api.AttemptCancelled
	}
	if err := c.Report(ctx, api.ExecutionReport{DispatchID: dispatchID, LeaseID: leaseID, SessionID: identity.SessionID, Sequence: sequence + 1, State: state, ActualUsage: report.ActualUsage, DurationMS: report.DurationMS, Result: report.Result, ErrorCode: report.ErrorCode, ErrorMessage: report.ErrorMessage, RetryAt: report.RetryAt}); err != nil {
		return false, err
	}
	return false, nil
}
