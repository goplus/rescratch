package postgres

import (
	"context"
	"database/sql"
	"errors"

	api "github.com/goplus/rescratch/api/scheduler"
)

var ErrFenced = errors.New("scheduler leadership changed")

// Takeover 只更新本地调度代次。策略和 ready 队列均由当前进程重建。
func (c *Core) Takeover(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.epoch.Load() != 0 {
		return ErrFenced
	}
	c.epoch.Store(1)
	return c.restoreReady(ctx)
}

func (c *Core) RecoverReadyLeases(ctx context.Context) error {
	// 挑选和更新使用同一条语句，避免回收覆盖已完成或重新领取的任务。
	_, err := c.db.ExecContext(ctx, `WITH due AS (
        SELECT id FROM scheduler.tasks WHERE status IN ('leased','running')
        AND lease_expires_at<=statement_timestamp()
        ORDER BY lease_expires_at LIMIT 10000 FOR UPDATE SKIP LOCKED)
        UPDATE scheduler.tasks t SET
        status=CASE WHEN retry_count+1 >= $1 THEN 'failed' ELSE 'queued' END,
        error_code='LEASE_EXPIRED',retry_count=retry_count+1,retry_at=NULL,
        finished_at=CASE WHEN retry_count+1 >= $1 THEN statement_timestamp() END,
        updated_at=statement_timestamp() FROM due WHERE t.id=due.id`, c.policy.MaxAttempts)
	if err != nil {
		return err
	}
	rows, err := c.db.QueryContext(ctx, `WITH due AS (
        SELECT id FROM scheduler.tasks WHERE status IN ('queued','ready') AND expires_at<=statement_timestamp()
        ORDER BY expires_at LIMIT 10000 FOR UPDATE SKIP LOCKED)
        UPDATE scheduler.tasks t SET status='expired',error_code='TASK_EXPIRED',
        finished_at=statement_timestamp(),updated_at=statement_timestamp()
        FROM due WHERE t.id=due.id RETURNING t.id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	expired := make(map[string]bool)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		expired[id] = true
	}
	if err = rows.Err(); err != nil {
		return err
	}
	if len(expired) > 0 {
		c.ready.Discard(expired)
	}
	return nil
}

func (c *Core) expireAttempts(context.Context, *sql.Tx, []api.PullItem) error { return nil }
