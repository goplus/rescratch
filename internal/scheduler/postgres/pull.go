package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

// Pull 从内存队列取出项目后，在数据库内一次性把 ready 项目转为 leased。
// 预留时已经绑定节点和会话，领取时必须再次核对，避免错误执行器拿到无法结算的任务。
func (c *Core) Pull(ctx context.Context, identity api.PullIdentity, request api.PullRequest, key string) (api.PullResponse, error) {
	if err := identity.Validate(); err != nil {
		return api.PullResponse{}, err
	}
	if err := request.Validate(); err != nil {
		return api.PullResponse{}, err
	}
	c.pushMu.Lock()
	if c.pullIdem == nil {
		c.pullIdem = make(map[string]pullResult)
	}
	now := time.Now()
	for id, old := range c.pullIdem {
		if now.Sub(old.created) >= 10*time.Minute {
			delete(c.pullIdem, id)
		}
	}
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
		result, execErr := tx.ExecContext(ctx, `UPDATE scheduler.task_attempts SET status='accepted'
 WHERE task_id=$1 AND settled_at IS NULL AND lease_id=$3
			 AND executor_id=$4 AND reservation_refs->'target'->>'session_id'=$2`, item.ItemID, identity.SessionID, item.LeaseID, identity.ExecutorID)
		if execErr != nil {
			c.forgetPull(identity, key, response)
			return api.PullResponse{}, execErr
		}
		if n, execErr := result.RowsAffected(); execErr != nil {
			c.forgetPull(identity, key, response)
			return api.PullResponse{}, execErr
		} else if n != 1 {
			c.forgetPull(identity, key, response)
			return api.PullResponse{}, errors.New("ready lease is owned by another executor session")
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
	c.pullIdem[keyFor(identity, key)] = pullResult{digest: pullRequestDigest(request), response: response, created: now}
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
	created  time.Time
}

func keyFor(identity api.PullIdentity, key string) string {
	return identity.ExecutorID + "\x00" + identity.SessionID + "\x00" + key
}

func pullRequestDigest(request api.PullRequest) string {
	b, _ := json.Marshal(request)
	return string(b)
}
