package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

// Pull 从内存队列取出项目后，在数据库内一次性把 ready 项目转为 leased。
// 事务失败时项目会回到队首，避免出现“已从内存取出但没有租约”的空洞。
func (c *Core) Pull(ctx context.Context, identity api.PullIdentity, request api.PullRequest, key string) (api.PullResponse, error) {
	if err := identity.Validate(); err != nil {
		return api.PullResponse{}, err
	}
	if err := request.Validate(); err != nil {
		return api.PullResponse{}, err
	}
	c.pushMu.Lock()
	if old, ok := c.pullIdem[keyFor(identity, key)]; ok {
		c.pushMu.Unlock()
		if old.digest != pullRequestDigest(request) {
			return api.PullResponse{}, scheduler.ErrPullIdempotencyReuse
		}
		return old.response, nil
	}
	c.pushMu.Unlock()
	response, err := c.ready.Pull(ctx, identity, request, key)
	if err != nil || len(response.Items) == 0 {
		return response, err
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		c.forgetPull(identity, key, response)
		items := make([]scheduler.ReadyItem, 0, len(response.Items))
		for _, pending := range response.Items {
			items = append(items, scheduler.ReadyItem{ItemID: pending.ItemID, ProjectID: pending.ProjectID, TaskType: pending.TaskType, Payload: pending.Payload, LeaseID: pending.LeaseID, LeaseExpiresAt: pending.LeaseExpiresAt})
		}
		_ = c.ready.Return(items)
		return api.PullResponse{}, err
	}
	defer tx.Rollback()
	for _, item := range response.Items {
		var ok bool
		err = tx.QueryRowContext(ctx, `UPDATE scheduler.tasks t SET status='leased',updated_at=clock_timestamp()
 SET ready_at=NULL WHERE t.id=$1 AND t.status='ready'
 RETURNING true`, item.ItemID).Scan(&ok)
		if errors.Is(err, sql.ErrNoRows) {
			c.forgetPull(identity, key, response)
			return api.PullResponse{}, errors.New("ready task is no longer available")
		}
		if err != nil {
			c.forgetPull(identity, key, response)
			return api.PullResponse{}, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE scheduler.task_attempts SET status='accepted',reservation_refs=jsonb_set(reservation_refs,'{target,session_id}',to_jsonb($2::text),true)
 WHERE task_id=$1 AND settled_at IS NULL AND lease_id=$3`, item.ItemID, identity.SessionID, item.LeaseID); err != nil {
			return api.PullResponse{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		c.forgetPull(identity, key, response)
		return api.PullResponse{}, err
	}
	for _, item := range response.Items {
		c.ready.Finish(item.ItemID)
	}
	c.pushMu.Lock()
	if c.pullIdem == nil {
		c.pullIdem = make(map[string]pullResult)
	}
	c.pullIdem[keyFor(identity, key)] = pullResult{digest: pullRequestDigest(request), response: response}
	c.pushMu.Unlock()
	return response, nil
}

func (c *Core) forgetPull(identity api.PullIdentity, key string, response api.PullResponse) {
	items := make([]scheduler.ReadyItem, 0, len(response.Items))
	for _, pending := range response.Items {
		items = append(items, scheduler.ReadyItem{ItemID: pending.ItemID, ProjectID: pending.ProjectID, TaskType: pending.TaskType, Payload: pending.Payload, LeaseID: pending.LeaseID, LeaseExpiresAt: pending.LeaseExpiresAt})
	}
	_ = c.ready.ForgetPull(identity, key, items)
}

type pullResult struct {
	digest   string
	response api.PullResponse
}

func keyFor(identity api.PullIdentity, key string) string {
	return identity.ExecutorID + "\x00" + identity.SessionID + "\x00" + key
}

func pullRequestDigest(request api.PullRequest) string {
	b, _ := json.Marshal(request)
	return string(b)
}
