package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

// Pull 在当前进程合并同键请求，租约由数据库原子分配。
func (c *Core) Pull(ctx context.Context, identity api.PullIdentity, request api.PullRequest, key string) (api.PullResponse, error) {
	if key == "" {
		return api.PullResponse{}, errors.New("missing pull key")
	}
	if err := identity.Validate(); err != nil {
		return api.PullResponse{}, err
	}
	if err := request.Validate(); err != nil {
		return api.PullResponse{}, err
	}
	// 同一会话的同键重试共用一次事务，不阻塞其他执行器的长轮询。
	value, err, _ := c.pulls.Do(keyFor(identity, key), func() (any, error) {
		response, err := c.claim(ctx, identity, request, key)
		return pullResult{response: response, request: request}, err
	})
	if err != nil {
		return api.PullResponse{}, err
	}
	result := value.(pullResult)
	if result.request != request {
		return api.PullResponse{}, scheduler.ErrPullIdempotencyReuse
	}
	return result.response, nil
}

type pullResult struct {
	request  api.PullRequest
	response api.PullResponse
	created  time.Time
}

func keyFor(identity api.PullIdentity, key string) string {
	return identity.ExecutorID + "\x00" + identity.SessionID + "\x00" + key
}

func (c *Core) noteQueued(n int) {
	c.pending.Add(int64(n))
	c.notifyPull()
}

// 新提交只唤醒一个等待者。满批时继续唤醒下一位，避免所有执行器同时查询。
func (c *Core) notifyPull() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// 所有空闲请求共用一个定时唤醒，覆盖未来到期、外部提交和遗漏的通知。
func (c *Core) scheduleProbe() {
	if c.probing.CompareAndSwap(false, true) {
		time.AfterFunc(200*time.Millisecond, func() {
			c.probing.Store(false)
			c.notifyPull()
		})
	}
}

func (c *Core) claim(ctx context.Context, identity api.PullIdentity, request api.PullRequest, key string) (api.PullResponse, error) {
	k := keyFor(identity, key)
	c.idemMu.Lock()
	old, ok := c.pullIdem[k]
	c.idemMu.Unlock()
	if ok && time.Since(old.created) < 10*time.Minute {
		if old.request != request {
			return api.PullResponse{}, scheduler.ErrPullIdempotencyReuse
		}
		return old.response, nil
	}
	deadline := time.Now().Add(time.Duration(request.WaitMS) * time.Millisecond)
	var response api.PullResponse
	for {
		items, err := c.leaseBatch(ctx, identity, request.MaxItems)
		if err != nil {
			return api.PullResponse{}, err
		}
		response.Items = items
		// 用本地提交量估算积压。短批说明当前可见任务已取尽，不额外 COUNT。
		if len(items) < request.MaxItems {
			c.pending.Store(0)
		} else {
			for {
				old := c.pending.Load()
				left := max(0, old-int64(len(items)))
				if c.pending.CompareAndSwap(old, left) {
					response.QueueDepth = int(left)
					break
				}
			}
		}
		if len(items) == request.MaxItems {
			c.notifyPull()
		}
		if len(items) > 0 {
			break
		}
		response.NextPollAfterMS = 200
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		c.scheduleProbe()
		select {
		case <-ctx.Done():
			return api.PullResponse{}, ctx.Err()
		case <-time.After(remaining):
		case <-c.wake:
			if time.Now().Before(deadline) {
				response.NextPollAfterMS = 0
				continue
			}
		}
		break
	}
	c.idemMu.Lock()
	c.pullIdem[k] = pullResult{request: request, response: response, created: time.Now()}
	c.idemMu.Unlock()
	return response, nil
}

// 锁定、分配租约和返回任务在一条语句中完成。UPDATE RETURNING 不保证顺序。
const leaseSQL = `WITH picked AS (
 SELECT id,coalesce(due_at,eligible_at) AS priority,created_at
 FROM scheduler.tasks
 WHERE status='queued' AND eligible_at<=statement_timestamp() AND (retry_at IS NULL OR retry_at<=statement_timestamp())
 AND (expires_at IS NULL OR expires_at>statement_timestamp())
 ORDER BY priority,created_at,id LIMIT $1 FOR UPDATE SKIP LOCKED
), leased AS (
 UPDATE scheduler.tasks t SET status='leased',dispatch_id=gen_random_uuid(),
 lease_id=gen_random_uuid(),attempt_id=gen_random_uuid(),executor_id=$2,session_id=$3,
 lease_expires_at=clock_timestamp()+$4*interval '1 microsecond',
 push_state=NULL,last_report_seq=0,updated_at=statement_timestamp()
 FROM picked p WHERE t.id=p.id AND (t.expires_at IS NULL OR t.expires_at>clock_timestamp())
 RETURNING t.id,t.payload,t.task_type,t.expires_at,t.checkpoint,t.checkpoint_version,
 t.dispatch_id,t.lease_id,t.attempt_id,t.lease_expires_at,p.priority,p.created_at
)
SELECT id,payload,task_type,expires_at,checkpoint,checkpoint_version,
 dispatch_id,lease_id,attempt_id,lease_expires_at FROM leased ORDER BY priority,created_at,id`

func (c *Core) leaseBatch(ctx context.Context, identity api.PullIdentity, limit int) ([]api.PullItem, error) {
	rows, err := c.db.QueryContext(ctx, leaseSQL, limit, identity.ExecutorID, identity.SessionID, c.policy.LeaseTTL.Microseconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]api.PullItem, 0, limit)
	for rows.Next() {
		var v api.PullItem
		var payload, checkpoint []byte
		if err := rows.Scan(&v.ItemID, &payload, &v.TaskType, &v.Deadline, &checkpoint, &v.CheckpointVersion, &v.DispatchID, &v.LeaseID, &v.AttemptID, &v.LeaseExpiresAt); err != nil {
			return nil, err
		}
		v.Payload = payload
		if string(checkpoint) != "null" {
			v.Checkpoint = checkpoint
		}
		v.LeaseExpiresAt = v.LeaseExpiresAt.UTC()
		var body struct {
			ProjectID int64 `json:"project_id"`
		}
		_ = json.Unmarshal(payload, &body)
		v.ProjectID = body.ProjectID
		items = append(items, v)
	}
	return items, rows.Err()
}
