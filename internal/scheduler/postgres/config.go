package postgres

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/scheduler"
)

// Bootstrap 仅初始化缺少的记录。重启时已有数据库配置和进度优先，不能清空预留。
func Bootstrap(ctx context.Context, db *sql.DB, c config.SchedulerConfig) error {
	if err := c.Validate(); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = bootstrap(ctx, tx, c); err != nil {
		return err
	}
	return tx.Commit()
}

func bootstrap(ctx context.Context, tx *sql.Tx, c config.SchedulerConfig) error {
	var err error
	if _, err = tx.ExecContext(ctx, `
        INSERT INTO scheduler.scheduler_state
            (scope_id,emergency_ratio,dispatch_delay_guard_ms,estimator_alpha,ratio_min,ratio_max,
             urgent_slack_ms,emergency_credit,emergency_credit_limit)
        VALUES ('default',$1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT (scope_id) DO NOTHING`,
		c.EmergencyRatio, c.DispatchDelayGuardMS, c.Estimator.Alpha, c.Estimator.RatioMin, c.Estimator.RatioMax,
		c.UrgentSlackMS, c.EmergencyCredit, c.EmergencyCreditLimit); err != nil {
		return err
	}
	// 并发启动时串行初始化同一范围。新增组沿用已生效的窗口长度和起点。
	if _, err = tx.ExecContext(ctx, `SELECT scope_id FROM scheduler.scheduler_state WHERE scope_id='default' FOR UPDATE`); err != nil {
		return err
	}
	var windowMS *int64
	var startedAt *time.Time
	err = tx.QueryRowContext(ctx, `
        SELECT fairness_window_ms,fairness_window_started_at
        FROM scheduler.scheduling_groups ORDER BY id LIMIT 1`).Scan(&windowMS, &startedAt)
	if errors.Is(err, sql.ErrNoRows) {
		windowMS = new(c.FairnessWindow.Milliseconds())
	} else if err != nil {
		return err
	}
	for _, g := range c.SchedulingGroups {
		if _, err = tx.ExecContext(ctx, `
            INSERT INTO scheduler.scheduling_groups
                (id,name,weight,fairness_window_ms,max_concurrency,queue_capacity,aging_after_ms,fairness_window_started_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,COALESCE($8,now())) ON CONFLICT (id) DO NOTHING`,
			g.ID, g.Name, g.Weight, windowMS, g.MaxConcurrency, g.QueueCapacity, g.AgingAfter.Milliseconds(), startedAt); err != nil {
			return err
		}
	}
	for _, p := range c.ResourcePools {
		if _, err = tx.ExecContext(ctx, `
            INSERT INTO scheduler.resource_pools (id,name,resource,unit,mode,scope_id,capacity,window_ms)
            VALUES ($1,$2,$3,$4,$5,$6,$7,NULLIF($8::bigint,0)) ON CONFLICT (id) DO NOTHING`,
			p.ID, p.Name, p.Resource, p.Unit, p.Mode, p.ScopeID, p.Capacity, p.Window.Milliseconds()); err != nil {
			return err
		}
	}
	return nil
}

const selectGroup = `
        SELECT id,name,weight,billing_resource,fairness_window_ms,max_concurrency,queue_capacity,
               aging_after_ms,fairness_settled_usage,fairness_reserved_usage,fairness_window_started_at,
               enabled,created_at,updated_at FROM scheduler.scheduling_groups`

func (s Store) Group(ctx context.Context, id string) (scheduler.SchedulingGroup, error) {
	return scanGroup(s.DB.QueryRowContext(ctx, selectGroup+` WHERE id=$1`, id))
}

func scanGroup(row scanner) (scheduler.SchedulingGroup, error) {
	var g scheduler.SchedulingGroup
	err := row.Scan(
		&g.ID, &g.Name, &g.Weight, &g.BillingResource, &g.FairnessWindowMS, &g.MaxConcurrency, &g.QueueCapacity,
		&g.AgingAfterMS, &g.FairnessSettledUsage, &g.FairnessReservedUsage, &g.FairnessWindowStartedAt,
		&g.Enabled, &g.CreatedAt, &g.UpdatedAt)
	return g, err
}

const selectPool = `
        SELECT id,name,resource,unit,mode,scope_id,capacity,reserved,consumed,window_ms,
               window_started_at,window_ends_at,cooldown_until,enabled,updated_at
        FROM scheduler.resource_pools`

func (s Store) Pool(ctx context.Context, id string) (scheduler.ResourcePool, error) {
	return scanPool(s.DB.QueryRowContext(ctx, selectPool+` WHERE id=$1`, id))
}

func scanPool(row scanner) (scheduler.ResourcePool, error) {
	var p scheduler.ResourcePool
	err := row.Scan(
		&p.ID, &p.Name, &p.Resource, &p.Unit, &p.Mode, &p.ScopeID, &p.Capacity, &p.Reserved, &p.Consumed,
		&p.WindowMS, &p.WindowStartedAt, &p.WindowEndsAt, &p.CooldownUntil, &p.Enabled, &p.UpdatedAt)
	return p, err
}
