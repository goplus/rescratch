package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

var ErrFenced = errors.New("scheduler leadership changed")

// Takeover 接管公平进度和预留，保留原领取会话的有效租约。
func (c *Core) Takeover(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.epoch.Load() != 0 {
		return ErrFenced
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var epoch int64
	if _, err = tx.ExecContext(ctx, `SELECT scope_id FROM scheduler.scheduler_state WHERE scope_id='default' FOR UPDATE`); err != nil {
		return err
	}
	if err = tx.QueryRowContext(ctx, `UPDATE scheduler.scheduler_state SET leader_epoch=leader_epoch+1,
        updated_at=clock_timestamp() WHERE scope_id='default' RETURNING leader_epoch`).Scan(&epoch); err != nil {
		return err
	}
	if err = advanceWindows(ctx, tx); err != nil {
		return err
	}
	if err = restoreAccounting(ctx, tx); err != nil {
		return err
	}
	c.queue = nil
	if err = c.refresh(ctx, tx); err != nil {
		c.queue = nil
		return err
	}
	// 在释放排他锁前发布本地代次，新请求读到已提交代次时本地值已就绪。
	c.epoch.Store(epoch)
	if err = tx.Commit(); err != nil {
		c.epoch.Store(0)
		c.queue = nil
		return err
	}
	return c.restoreReady(ctx)
}

// restoreReady 只从已提交的 ready 行重建内存前缀。任务顺序以 ready_sequence 为准，
// 因此 Core 重启不会重新执行公平排序，也不会丢失已经完成资源预留的任务。
func (c *Core) restoreReady(ctx context.Context) error {
	c.ready.Reset()
	return c.enqueuePersistedReady(ctx)
}

// RecoverReadyLeases 只回收已领取的 Pull 租约。历史主动派发的未知结果不能据此重派。
// 与 Push 争用同一尝试行，释放预留、重新入队和写事件在同一事务提交。
func (c *Core) RecoverReadyLeases(ctx context.Context) error {
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = c.guardEpoch(ctx, tx); err != nil {
		return err
	}
	var records []dispatchRecord
	var groups, pools []string
	err = each(ctx, tx, dispatchRows+`a.settled_at IS NULL AND a.reservation_refs @> '{"pull":true}'
 AND a.lease_expires_at<=statement_timestamp() AND t.status IN ('leased','running')
 ORDER BY a.lease_expires_at LIMIT 256 FOR NO KEY UPDATE OF t,a SKIP LOCKED`, func(row scanner) error {
		v, err := readDispatch(row)
		if err != nil {
			return err
		}
		records = append(records, v)
		groups = append(groups, v.group)
		pools = append(pools, v.Dispatch.ResourcePoolIDs...)
		return nil
	})
	if err != nil || len(records) == 0 {
		return err
	}
	b := settlement{groups: deltas{}, charges: deltas{}, pools: map[string]scheduler.ResourcePool{}}
	if err = b.lock(ctx, tx, groups, pools, nil); err != nil {
		return err
	}
	for _, v := range records {
		d := v.Dispatch
		var raw []byte
		if err = tx.QueryRowContext(ctx, `UPDATE scheduler.task_attempts SET status='expired',settled_at=statement_timestamp(),finished_at=statement_timestamp(),error_code='LEASE_EXPIRED'
 WHERE id=$1 RETURNING actual_usage`, d.AttemptID).Scan(&raw); err != nil {
			return err
		}
		var usage api.ResourceVector
		if err = json.Unmarshal(raw, &usage); err != nil {
			return err
		}
		for _, h := range v.holds {
			p := b.pools[h.ID]
			release := h.Amount
			if p.Mode == "window" {
				release = max(0, release-usage[p.Resource])
			}
			if release > 0 {
				b.charges.add(h.ID, release, 0)
			}
		}
		b.groups.add(v.group, v.duration, 0)
		if err = requireRelease(tx.ExecContext(ctx, `UPDATE scheduler.tasks SET status='queued',retry_at=NULL,updated_at=statement_timestamp() WHERE id=$1`, d.TaskID)); err != nil {
			return err
		}
		b.events = append(b.events, event{task: d.TaskID, attempt: d.AttemptID, executor: v.Target.ExecutorID, kind: "lease_expired", status: api.TaskQueued})
	}
	if err = b.flush(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// 按原派发引用还原未结清的余额。窗口累计已在每次进度事务内入账，不重放。
func restoreAccounting(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `WITH pending AS (
    SELECT t.group_id, sum(a.effective_duration_ms) AS reserved
    FROM scheduler.task_attempts a JOIN scheduler.tasks t ON t.id=a.task_id
    WHERE a.settled_at IS NULL GROUP BY t.group_id
 ), recent AS (
    SELECT t.group_id, sum(COALESCE(a.duration_ms,a.effective_duration_ms)) AS settled
    FROM scheduler.task_attempts a JOIN scheduler.tasks t ON t.id=a.task_id
    JOIN scheduler.scheduling_groups g ON g.id=t.group_id
    WHERE a.settled_at >= (SELECT min(fairness_window_started_at) FROM scheduler.scheduling_groups)
      AND a.settled_at >= g.fairness_window_started_at AND a.error_code IS DISTINCT FROM 'DISPATCH_REJECTED' AND a.status<>'expired'
    GROUP BY t.group_id
 ) UPDATE scheduler.scheduling_groups g SET fairness_reserved_usage=COALESCE(p.reserved,0),
    fairness_settled_usage=LEAST(COALESCE(r.settled,0),9223372036854775807)::bigint,updated_at=clock_timestamp()
    FROM scheduler.scheduling_groups all_groups LEFT JOIN pending p ON p.group_id=all_groups.id
    LEFT JOIN recent r ON r.group_id=all_groups.id WHERE g.id=all_groups.id;
 WITH holds AS (
    SELECT p.id,sum(GREATEST(0,(h->>'amount')::bigint - CASE WHEN p.mode='window'
        THEN COALESCE((a.actual_usage->>p.resource)::bigint,0) ELSE 0 END)) AS reserved
    FROM scheduler.task_attempts a CROSS JOIN LATERAL jsonb_array_elements(a.reservation_refs->'holds') h
    JOIN scheduler.resource_pools p ON p.id=h->>'id'
    WHERE a.settled_at IS NULL AND p.mode IN ('window','concurrency') GROUP BY p.id
 ) UPDATE scheduler.resource_pools p SET reserved=COALESCE(h.reserved,0),updated_at=clock_timestamp()
   FROM scheduler.resource_pools pools LEFT JOIN holds h ON h.id=pools.id
   WHERE p.id=pools.id AND p.mode IN ('window','concurrency')`)
	return err
}
