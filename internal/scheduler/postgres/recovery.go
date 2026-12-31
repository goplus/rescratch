package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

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
	rows, err := c.db.QueryContext(ctx, `SELECT id,retry_count FROM scheduler.tasks WHERE status IN ('leased','running') AND lease_expires_at IS NOT NULL AND lease_expires_at<=statement_timestamp() FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return err
	}
	defer rows.Close()
	type expired struct {
		id    string
		retry int
	}
	var all []expired
	for rows.Next() {
		var e expired
		if err = rows.Scan(&e.id, &e.retry); err != nil {
			return err
		}
		all = append(all, e)
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, e := range all {
		if e.retry+1 >= c.policy.MaxAttempts {
			_, err = c.db.ExecContext(ctx, `UPDATE scheduler.tasks SET status='failed',error_code='LEASE_EXPIRED',finished_at=statement_timestamp(),updated_at=statement_timestamp() WHERE id=$1`, e.id)
		} else {
			_, err = c.db.ExecContext(ctx, `UPDATE scheduler.tasks SET status='queued',retry_count=retry_count+1,executor_id=NULL,lease_expires_at=NULL,retry_at=NULL,updated_at=statement_timestamp() WHERE id=$1`, e.id)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *Core) expireAttempts(context.Context, *sql.Tx, []api.PullItem) error { return nil }

var _ = time.Time{}
