package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

var ErrFenced = errors.New("scheduler leadership changed")

// Recover 由被选为主实例的新 Core 调用一次。接管提交后即使远端暂时不可达，
// 也只需重试 ReconcilePending，不要重新接管或清空预留。
func (c *Core) Recover(ctx context.Context, adapter api.RecoveryAdapter) error {
	if adapter == nil {
		return errors.New("missing scheduler recovery adapter")
	}
	if err := c.Takeover(ctx); err != nil {
		return err
	}
	return c.ReconcilePending(ctx, adapter)
}

// Takeover 在新主实例启动时接管持久化的调度进度。随后每轮必须执行 ReconcilePending。
// 与 Recover 拆开调用时，上游暂时不可达也不会使进程反复接管、重置节点会话。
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
	return c.restoreReady(ctx)
}

// restoreReady 只从已提交的 ready 行重建内存前缀。任务顺序以 ready_sequence 为准，
// 因此 Core 重启不会重新执行公平排序，也不会丢失已经完成资源预留的任务。
func (c *Core) restoreReady(ctx context.Context) error {
	c.ready.Reset()
	rows, err := c.db.QueryContext(ctx, `SELECT t.id,t.payload,t.task_type,a.lease_id,a.lease_expires_at
 FROM scheduler.tasks t JOIN scheduler.task_attempts a ON a.task_id=t.id AND a.settled_at IS NULL
 WHERE t.status='ready' ORDER BY t.ready_sequence,t.id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var items []scheduler.ReadyItem
	for rows.Next() {
		var item scheduler.ReadyItem
		if err := rows.Scan(&item.ItemID, &item.Payload, &item.TaskType, &item.LeaseID, &item.LeaseExpiresAt); err != nil {
			return err
		}
		if c.ready.Contains(item.ItemID) {
			continue
		}
		var body struct {
			ProjectID int64 `json:"project_id"`
		}
		if json.Unmarshal(item.Payload, &body) == nil {
			item.ProjectID = body.ProjectID
		}
		if err := c.ready.Push(item); err != nil {
			return err
		}
		items = append(items, item)
	}
	return rows.Err()
}

// RecoverReadyLeases 处理 Core 重启时已经领取但尚未结算的租约。
// 未过期租约保留给原 Executor 对账，已过期租约回到 queued，等待新的 Ready 调度。
func (c *Core) RecoverReadyLeases(ctx context.Context) error {
	_, err := c.db.ExecContext(ctx, `WITH expired AS (
 UPDATE scheduler.task_attempts a SET status='expired',settled_at=clock_timestamp(),error_code='LEASE_EXPIRED'
 FROM scheduler.tasks t WHERE a.task_id=t.id AND a.settled_at IS NULL AND t.status IN ('ready','leased','running')
 AND a.lease_expires_at<=clock_timestamp() RETURNING t.id
 ) UPDATE scheduler.tasks t SET status='queued',retry_at=NULL,ready_at=NULL,ready_sequence=NULL,updated_at=clock_timestamp()
 WHERE t.id IN (SELECT id FROM expired) AND t.status IN ('ready','leased','running')`)
	return err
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
      AND a.settled_at >= g.fairness_window_started_at AND a.error_code IS DISTINCT FROM 'DISPATCH_REJECTED'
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

const reconcilePageSize = 128

type pendingDispatch struct {
	id     string     // 原派发 ID
	target api.Target // 原执行器会话与地址
}

const pendingCondition = `a.settled_at IS NULL AND (a.status IN ('created','unknown') OR a.lease_expires_at IS NULL
   OR a.lease_expires_at<=statement_timestamp()
   OR e.session_id IS DISTINCT FROM a.reservation_refs->'target'->>'session_id'
   OR e.last_heartbeat_at IS NULL OR e.last_heartbeat_at<statement_timestamp()-$1*interval '1 microsecond')`

// StillPending 在本地发送保护解除后复核，避免对账使用写回前读到的旧状态。
func (c *Core) StillPending(ctx context.Context, id string) (bool, error) {
	var pending bool
	err := c.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM scheduler.task_attempts a
 JOIN scheduler.executors e ON e.id=a.executor_id WHERE a.dispatch_id=$2 AND `+pendingCondition+`)`, c.policy.HeartbeatTTL/time.Microsecond, id).Scan(&pending)
	return pending, err
}

// 逐页读出原派发目标，先释放查询连接再调用适配器。扫描期间新增的记录可由下一轮处理。
func (c *Core) pendingPage(ctx context.Context, after, executorID string) ([]pendingDispatch, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT a.dispatch_id,a.reservation_refs->'target' FROM scheduler.task_attempts a
   JOIN scheduler.executors e ON e.id=a.executor_id
   WHERE ($4='' OR a.executor_id=$4) AND a.dispatch_id>$2::uuid AND `+pendingCondition+`
   ORDER BY a.dispatch_id LIMIT $3`, c.policy.HeartbeatTTL/time.Microsecond, after, reconcilePageSize, executorID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var page []pendingDispatch
	for rows.Next() {
		var v pendingDispatch
		var raw []byte
		if err = rows.Scan(&v.id, &raw); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(raw, &v.target); err != nil {
			return nil, err
		}
		page = append(page, v)
	}
	return page, rows.Err()
}

// ReconcilePending 在数据库事务外查询原执行器。租约超时本身不授权重新派发。
func (c *Core) ReconcilePending(ctx context.Context, adapter api.RecoveryAdapter) error {
	return c.ReconcileExecutor(ctx, adapter, "", nil)
}

// ReconcileExecutor 按节点隔离慢查询。空节点表示全量恢复，回调仅在释放资源后执行。
func (c *Core) ReconcileExecutor(ctx context.Context, adapter api.RecoveryAdapter, executorID string, released func()) error {
	if adapter == nil {
		return errors.New("missing scheduler recovery adapter")
	}
	after := "00000000-0000-0000-0000-000000000000"
	var failures []error
	for {
		page, err := c.pendingPage(ctx, after, executorID)
		if err != nil {
			return err
		}
		for _, v := range page {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err = c.inspect(ctx, adapter, v, released); err != nil {
				if errors.Is(err, ErrFenced) {
					return err
				}
				if !errors.Is(err, api.ErrRecoveryDeferred) {
					failures = append(failures, fmt.Errorf("inspect dispatch %s: %w", v.id, err))
				}
			}
			after = v.id
		}
		if len(page) < reconcilePageSize {
			return errors.Join(failures...)
		}
	}
}

func (c *Core) inspect(ctx context.Context, adapter api.RecoveryAdapter, v pendingDispatch, released func()) error {
	status, err := adapter.Inspect(ctx, v.target, v.id)
	if err != nil {
		return err
	}
	recorded, settled, err := c.record(ctx, v.id, status)
	if err == nil && recorded == api.Rejected && released != nil {
		released()
	}
	if err != nil || settled {
		return err
	}
	if status == api.Rejected && recorded == api.Accepted {
		return errors.New("executor rejected a previously accepted dispatch")
	}
	if status != api.Accepted || recorded != api.Accepted {
		return nil
	}
	r, err := adapter.FinalReport(ctx, v.target, v.id)
	if err != nil || r == nil {
		return err
	}
	if r.DispatchID != v.id || !terminal(r.State) {
		return ErrInvalidReport
	}
	err = c.applyReport(ctx, *r, true)
	if err == nil && released != nil {
		released()
	}
	return err
}
