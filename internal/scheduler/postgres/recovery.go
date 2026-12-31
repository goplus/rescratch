package postgres

import (
	"context"
	"errors"
)

var ErrFenced = errors.New("scheduler leadership changed")

// Takeover 只更新本地调度代次。已领取的租约继续有效。
func (c *Core) Takeover(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.epoch.Load() != 0 {
		return ErrFenced
	}
	c.epoch.Store(1)
	return nil
}

func (c *Core) RecoverLeases(ctx context.Context) error {
	// 挑选和更新使用同一条语句，避免回收覆盖已完成或重新领取的任务。
	res, err := c.db.ExecContext(ctx, `WITH due AS (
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
	if n, _ := res.RowsAffected(); n > 0 {
		c.notifyPull()
	}
	_, err = c.db.ExecContext(ctx, `WITH due AS (
        SELECT id FROM scheduler.tasks WHERE status='queued' AND expires_at<=statement_timestamp()
        ORDER BY expires_at LIMIT 10000 FOR UPDATE SKIP LOCKED)
        UPDATE scheduler.tasks t SET status='expired',error_code='TASK_EXPIRED',
        finished_at=statement_timestamp(),updated_at=statement_timestamp()
        FROM due WHERE t.id=due.id`)
	return err
}
