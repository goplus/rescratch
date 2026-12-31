package postgres

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"github.com/goplus/rescratch/internal/scheduler"
)

var configuredPolicies sync.Map // *sql.DB -> scheduler.Policy

func rememberPolicy(db *sql.DB, c scheduler.SiteConfig) error {
	p, err := policyFromSiteConfig(c, 30*time.Minute)
	if err != nil {
		return err
	}
	configuredPolicies.Store(db, p)
	return nil
}

// Bootstrap 只校验配置并缓存进程内策略，数据库不保存调度组和资源池。
func Bootstrap(ctx context.Context, db *sql.DB, c scheduler.SiteConfig) error {
	_ = ctx
	if err := c.Validate(); err != nil {
		return err
	}
	return rememberPolicy(db, c)
}
func bootstrap(context.Context, *sql.Tx, scheduler.SiteConfig) error { return nil }

func (s Store) Group(context.Context, string) (scheduler.SchedulingGroup, error) {
	return scheduler.SchedulingGroup{}, errors.New("scheduler groups are loaded from configuration")
}
func (s Store) Pool(context.Context, string) (scheduler.ResourcePool, error) {
	return scheduler.ResourcePool{}, errors.New("resource pools are loaded from configuration")
}
