package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/goplus/rescratch/internal/scheduler"
)

func (s Store) Group(ctx context.Context, id string) (scheduler.SchedulingGroup, error) {
	return scheduler.SchedulingGroup{}, errors.New("scheduler groups are loaded from configuration")
}
func scanGroup(row scanner) (scheduler.SchedulingGroup, error) {
	var g scheduler.SchedulingGroup
	err := row.Scan(&g.ID, &g.Name, &g.Weight, &g.BillingResource, &g.FairnessWindowMS, &g.MaxConcurrency, &g.QueueCapacity, &g.AgingAfterMS, &g.FairnessSettledUsage, &g.FairnessReservedUsage, &g.FairnessWindowStartedAt, &g.Enabled, &g.CreatedAt, &g.UpdatedAt)
	return g, err
}
func (s Store) Pool(ctx context.Context, id string) (scheduler.ResourcePool, error) {
	return scheduler.ResourcePool{}, errors.New("resource pools are loaded from configuration")
}
func scanPool(row scanner) (scheduler.ResourcePool, error) {
	var p scheduler.ResourcePool
	err := row.Scan(&p.ID, &p.Name, &p.Resource, &p.Unit, &p.Mode, &p.ScopeID, &p.Capacity, &p.Reserved, &p.Consumed, &p.WindowMS, &p.WindowStartedAt, &p.WindowEndsAt, &p.CooldownUntil, &p.Enabled, &p.UpdatedAt)
	return p, err
}

// Bootstrap 只校验配置。调度组、资源池和节点状态均驻留进程内。
func Bootstrap(ctx context.Context, db *sql.DB, c scheduler.SiteConfig) error {
	_ = ctx
	_ = db
	return c.Validate()
}

func bootstrap(context.Context, *sql.Tx, scheduler.SiteConfig) error { return nil }
