package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

var ErrFenced = errors.New("scheduler leadership changed")

// Recover 由被选为主实例的新 Core 调用一次。接管提交后即使远端暂时不可达，
// 也只需重试 ReconcilePending，不要重新接管或清空预留。
func (c *Core) Recover(ctx context.Context, adapter api.RecoveryAdapter) error {
	if adapter == nil {
		return errors.New("missing scheduler recovery adapter")
	}
	if err := c.takeover(ctx); err != nil {
		return err
	}
	return c.ReconcilePending(ctx, adapter)
}

func (c *Core) takeover(ctx context.Context) error {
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
	if _, err = tx.ExecContext(ctx, `UPDATE scheduler.executors SET session_id=NULL,latest_snapshot=NULL,
        last_heartbeat_at=NULL,updated_at=clock_timestamp()`); err != nil {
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
	return nil
}

// 按原派发引用还原未结清的余额。窗口累计已在每次进度事务内入账，不重放。
func restoreAccounting(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `WITH usage AS (
        SELECT g.id,
            COALESCE(sum(a.effective_duration_ms) FILTER (WHERE a.settled_at IS NULL),0) AS reserved,
            COALESCE(sum(COALESCE(a.duration_ms,a.effective_duration_ms)) FILTER (
                WHERE a.settled_at>=g.fairness_window_started_at AND a.error_code IS DISTINCT FROM 'DISPATCH_REJECTED'),0) AS settled
        FROM scheduler.scheduling_groups g LEFT JOIN scheduler.tasks t ON t.group_id=g.id
        LEFT JOIN scheduler.task_attempts a ON a.task_id=t.id
        GROUP BY g.id
    ) UPDATE scheduler.scheduling_groups g SET fairness_reserved_usage=u.reserved,
        fairness_settled_usage=u.settled,updated_at=clock_timestamp() FROM usage u WHERE u.id=g.id;
    WITH holds AS (
        SELECT h->>'id' AS id,(h->>'amount')::bigint AS amount,a.actual_usage
        FROM scheduler.task_attempts a, LATERAL jsonb_array_elements(a.reservation_refs->'holds') h
        WHERE a.settled_at IS NULL
    ) UPDATE scheduler.resource_pools p SET reserved=COALESCE((
        SELECT sum(GREATEST(0,h.amount-CASE WHEN p.mode='window'
            THEN COALESCE((h.actual_usage->>p.resource)::bigint,0) ELSE 0 END))
        FROM holds h WHERE h.id=p.id),0),updated_at=clock_timestamp()`)
	return err
}

// ReconcilePending 在数据库事务外查询原执行器。租约超时本身不授权重新派发。
func (c *Core) ReconcilePending(ctx context.Context, adapter api.RecoveryAdapter) error {
	if adapter == nil {
		return errors.New("missing scheduler recovery adapter")
	}
	rows, err := c.db.QueryContext(ctx, `SELECT a.dispatch_id FROM scheduler.task_attempts a
        JOIN scheduler.executors e ON e.id=a.executor_id
        WHERE a.settled_at IS NULL AND (a.status IN ('created','unknown') OR a.lease_expires_at IS NULL
        OR a.lease_expires_at<=statement_timestamp()
        OR e.session_id IS DISTINCT FROM a.reservation_refs->'target'->>'session_id'
        OR e.last_heartbeat_at IS NULL OR e.last_heartbeat_at<statement_timestamp()-$1*interval '1 microsecond')
        ORDER BY a.dispatch_id`, c.policy.HeartbeatTTL/time.Microsecond)
	if err != nil {
		return err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	var failures []error
	for _, id := range ids {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err = c.inspect(ctx, adapter, id); err != nil {
			if errors.Is(err, ErrFenced) {
				return err
			}
			failures = append(failures, fmt.Errorf("inspect dispatch %s: %w", id, err))
		}
	}
	return errors.Join(failures...)
}

func (c *Core) inspect(ctx context.Context, adapter api.RecoveryAdapter, id string) error {
	v, err := c.Lookup(ctx, id)
	if err != nil {
		return err
	}
	status, err := adapter.Inspect(ctx, v.Target, id)
	if err != nil {
		return err
	}
	recorded, err := c.Record(ctx, id, status)
	if err != nil {
		return err
	}
	if status == api.Rejected && recorded == api.Accepted {
		return errors.New("executor rejected a previously accepted dispatch")
	}
	if status != api.Accepted || recorded != api.Accepted {
		return nil
	}
	r, err := adapter.FinalReport(ctx, v.Target, id)
	if err != nil || r == nil {
		return err
	}
	if r.DispatchID != id || !terminal(r.State) {
		return ErrInvalidReport
	}
	return c.applyReport(ctx, *r, true)
}
