package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

// Pull 从内存队列取出项目后，在数据库内一次性把 ready 项目转为 leased。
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
	// 空领取没有租约，仅由进程内缓存重放。非空领取先查已提交的凭据。
	token := fmt.Sprintf("%x", sha256.Sum256([]byte(keyFor(identity, key))))
	var record struct {
		Digest   string
		Response string
	}
	var raw []byte
	err := c.db.QueryRowContext(ctx, `SELECT pull_receipts->$1::text FROM scheduler.tasks
        WHERE pull_receipts IS NOT NULL AND pull_receipts ? $1 AND pull_receipts_until>statement_timestamp()
        AND (pull_receipts->$1::text->>'until')::timestamptz>statement_timestamp()`, token).Scan(&raw)
	if err == nil {
		var response api.PullResponse
		if err = json.Unmarshal(raw, &record); err != nil {
			return response, err
		}
		if record.Digest != pullRequestDigest(request) {
			return response, scheduler.ErrPullIdempotencyReuse
		}
		err = json.Unmarshal([]byte(record.Response), &response)
		return response, err
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return api.PullResponse{}, err
	}
	response, err := c.ready.Pull(ctx, identity, request, key)
	if err != nil {
		return response, err
	}
	if len(response.Items) > 0 {
		original := response
		response.Items = slices.Clone(original.Items)
		if err := c.bindLease(ctx, identity, &response, token, pullRequestDigest(request)); err != nil {
			c.forgetPull(identity, key, original)
			return api.PullResponse{}, err
		}
		for _, item := range original.Items {
			c.ready.Finish(item.ItemID)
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
func (c *Core) bindLease(ctx context.Context, id api.PullIdentity, response *api.PullResponse, token, digest string) error {
	items := response.Items
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// 将派发和短期重放凭据一起提交，租约按数据库时间计算。
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,1))`, token); err != nil {
		return err
	}
	var exists bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM scheduler.tasks WHERE pull_receipts IS NOT NULL
        AND pull_receipts ? $1 AND pull_receipts_until>statement_timestamp()
        AND (pull_receipts->$1::text->>'until')::timestamptz>statement_timestamp())`, token).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return errors.New("concurrent pull committed, retry original key")
	}
	for i := range items {
		var until time.Time
		err = tx.QueryRowContext(ctx, `UPDATE scheduler.tasks SET status='leased',executor_id=$2,session_id=$3,
        lease_expires_at=clock_timestamp()+$4*interval '1 microsecond',push_state=NULL,last_report_seq=0,updated_at=statement_timestamp()
        WHERE id=$1 AND status='ready' AND lease_id=$5 AND (expires_at IS NULL OR expires_at>clock_timestamp())
        RETURNING lease_expires_at`, items[i].ItemID, id.ExecutorID, id.SessionID, c.policy.LeaseTTL.Microseconds(), items[i].LeaseID).Scan(&until)
		if errors.Is(err, sql.ErrNoRows) {
			items[i].LeaseExpiresAt = time.Time{}
			continue
		}
		if err != nil {
			return err
		}
		items[i].LeaseExpiresAt = until.UTC()
	}
	response.Items = slices.DeleteFunc(items, func(item api.PullItem) bool { return item.LeaseExpiresAt.IsZero() })
	if len(response.Items) == 0 {
		response.NextPollAfterMS = 200
	} else {
		data, err := json.Marshal(response)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE scheduler.tasks
        SET pull_receipts=coalesce(pull_receipts,'{}')||jsonb_build_object($2::text,
        jsonb_build_object('digest',$3::text,'response',$4::text,'until',statement_timestamp()+interval '10 minutes')),
        pull_receipts_until=statement_timestamp()+interval '10 minutes' WHERE id=$1`, response.Items[0].ItemID, token, digest, string(data))
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}
