package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

// Pull 从内存队列取出项目后，在数据库内一次性把 ready 项目转为 leased。
func (c *Core) Pull(ctx context.Context, identity api.PullIdentity, request api.PullRequest, key string) (api.PullResponse, error) {
	if err := identity.Validate(); err != nil {
		return api.PullResponse{}, err
	}
	if err := request.Validate(); err != nil {
		return api.PullResponse{}, err
	}
	// 同一会话的同键重试共用一次事务，不阻塞其他执行器的长轮询。
	value, err, _ := c.pulls.Do(keyFor(identity, key), func() (any, error) {
		response, err := c.claim(ctx, identity, request, key)
		return pullResult{response: response, digest: pullRequestDigest(request)}, err
	})
	if err != nil {
		return api.PullResponse{}, err
	}
	result := value.(pullResult)
	if result.digest != pullRequestDigest(request) {
		return api.PullResponse{}, scheduler.ErrPullIdempotencyReuse
	}
	return result.response, nil
}

func (c *Core) claim(ctx context.Context, identity api.PullIdentity, request api.PullRequest, key string) (api.PullResponse, error) {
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
	if err != nil {
		return response, err
	}
	if len(response.Items) > 0 {
		response.Items = slices.Clone(response.Items)
		if err := c.bindLease(ctx, identity, response.Items); err != nil {
			c.forgetPull(identity, key, response)
			return api.PullResponse{}, err
		}
		for _, item := range response.Items {
			c.ready.Finish(item.ItemID)
		}
		response.Items = slices.DeleteFunc(response.Items, func(item api.PullItem) bool { return item.LeaseExpiresAt.IsZero() })
		if len(response.Items) == 0 {
			response.NextPollAfterMS = 200
		}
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
	_ = c.ready.ForgetPull(identity, key, response.Items)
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

// bindLease 将整批任务与同一领取会话绑定。租期从领取时开始，排队时间不占租期。
func (c *Core) bindLease(ctx context.Context, id api.PullIdentity, items []api.PullItem) error {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	leaseUntil := time.Now().Add(c.policy.LeaseTTL)
	for i := range items {
		var ok bool
		err = tx.QueryRowContext(ctx, `UPDATE scheduler.tasks SET status='leased',executor_id=$2,session_id=$3,lease_expires_at=$4,push_state=NULL,last_report_seq=0,updated_at=statement_timestamp()
			WHERE id=$1 AND status='ready' AND lease_id=$5 AND (expires_at IS NULL OR expires_at>statement_timestamp()) RETURNING true`, items[i].ItemID, id.ExecutorID, id.SessionID, leaseUntil, items[i].LeaseID).Scan(&ok)
		if errors.Is(err, sql.ErrNoRows) {
			items[i].LeaseExpiresAt = time.Time{}
			continue
		}
		if err != nil {
			return err
		}
		items[i].LeaseExpiresAt = leaseUntil.UTC()
	}
	return tx.Commit()
}
