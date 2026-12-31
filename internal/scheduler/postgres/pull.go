package postgres

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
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

// bindLease 将整批任务与同一领取会话绑定。租期从领取时开始，排队时间不占租期。
func (c *Core) bindLease(ctx context.Context, id api.PullIdentity, items []api.PullItem) error {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = c.guardEpoch(ctx, tx); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO scheduler.executors(id,name,task_types,max_concurrency)
 VALUES($1,$1,$2,0) ON CONFLICT(id) DO NOTHING`, id.ExecutorID, pq.Array(slices.Sorted(maps.Keys(c.policy.Types)))); err != nil {
		return err
	}
	var tasks, leases []string
	for _, item := range items {
		tasks = append(tasks, item.ItemID)
		leases = append(leases, item.LeaseID)
	}
	var expires time.Time
	var bound []string
	err = tx.QueryRowContext(ctx, `WITH requested AS (
 SELECT * FROM unnest($1::uuid[],$2::uuid[]) AS x(task,lease)
 ), claimed AS (
 UPDATE scheduler.tasks t SET status='leased',ready_at=NULL,updated_at=statement_timestamp()
 FROM requested r WHERE t.id=r.task AND t.status='ready' AND (t.expires_at IS NULL OR t.expires_at>statement_timestamp())
 AND EXISTS(SELECT FROM scheduler.executors WHERE id=$3 AND enabled)
 RETURNING t.id,r.lease
 ), bound AS (
 UPDATE scheduler.task_attempts a SET status='accepted',executor_id=$3,
 lease_expires_at=statement_timestamp()+$5*interval '1 microsecond',
 reservation_refs=jsonb_set(a.reservation_refs,'{target}',jsonb_build_object('executor_id',$3::text,'session_id',$4::text))
 FROM claimed c WHERE a.task_id=c.id AND a.lease_id=c.lease AND a.status='created'
 AND a.executor_id IS NULL AND a.settled_at IS NULL AND a.reservation_refs @> '{"pull":true}'
 RETURNING a.lease_id,a.lease_expires_at
 ) SELECT array_agg(lease_id),coalesce(max(lease_expires_at),statement_timestamp()) FROM bound`,
		pq.Array(tasks), pq.Array(leases), id.ExecutorID, id.SessionID, c.policy.LeaseTTL.Microseconds()).Scan(pq.Array(&bound), &expires)
	if err != nil {
		return err
	}
	// 未领取项必须全部是本批过期任务，否则回滚，避免丢失仍可领取的项目。
	var claimed map[string]bool
	if len(bound) != len(items) {
		claimed = make(map[string]bool, len(bound))
		for _, lease := range bound {
			claimed[lease] = true
		}
		var expired []api.PullItem
		for _, item := range items {
			if !claimed[item.LeaseID] {
				expired = append(expired, item)
			}
		}
		if err = c.expireAttempts(ctx, tx, expired); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	for i := range items {
		if claimed == nil || claimed[items[i].LeaseID] {
			items[i].LeaseExpiresAt = expires.UTC()
		} else {
			items[i].LeaseExpiresAt = time.Time{}
		}
	}
	return nil
}
