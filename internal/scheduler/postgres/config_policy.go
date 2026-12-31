package postgres

import (
	"errors"
	"fmt"
	"time"

	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/scheduler"
)

// PolicyFromConfig 根据 Scheduler YAML 构造进程内策略。组必须显式绑定任务类型。
func PolicyFromConfig(cfg config.SchedulerConfig, lease time.Duration) (scheduler.Policy, error) {
	if lease < time.Microsecond {
		return scheduler.Policy{}, errors.New("invalid scheduler lease duration")
	}
	if err := cfg.Validate(); err != nil {
		return scheduler.Policy{}, fmt.Errorf("invalid scheduler configuration: %w", err)
	}
	site := scheduler.SiteConfig{FairnessWindow: cfg.FairnessWindow, DispatchDelayGuardMS: cfg.DispatchDelayGuardMS, UrgentSlackMS: cfg.UrgentSlackMS, EmergencyRatio: cfg.EmergencyRatio, EmergencyCredit: cfg.EmergencyCredit, EmergencyCreditLimit: cfg.EmergencyCreditLimit, Estimator: scheduler.SiteEstimator{Alpha: cfg.Estimator.Alpha, RatioMin: cfg.Estimator.RatioMin, RatioMax: cfg.Estimator.RatioMax}}
	for _, g := range cfg.SchedulingGroups {
		site.SchedulingGroups = append(site.SchedulingGroups, scheduler.SiteGroup{ID: g.ID, Name: g.Name, TaskType: g.TaskType, Weight: g.Weight, MaxConcurrency: g.MaxConcurrency, QueueCapacity: g.QueueCapacity, AgingAfter: g.AgingAfter})
	}
	for _, p := range cfg.ResourcePools {
		site.ResourcePools = append(site.ResourcePools, scheduler.SiteResourcePool{ID: p.ID, Name: p.Name, Resource: p.Resource, Unit: p.Unit, Mode: p.Mode, ScopeID: p.ScopeID, Capacity: p.Capacity, Window: p.Window})
	}
	for id, t := range cfg.TaskTypes {
		if site.TaskTypes == nil {
			site.TaskTypes = map[string]scheduler.SiteTaskType{}
		}
		site.TaskTypes[id] = scheduler.SiteTaskType{ResourcePoolIDs: t.ResourcePoolIDs, DefaultDurationMS: t.DefaultDurationMS, DefaultUsage: t.DefaultUsage, AllowZeroCost: t.AllowZeroCost}
	}
	return policyFromSiteConfig(site, lease)
}

func policyFromSiteConfig(cfg scheduler.SiteConfig, lease time.Duration) (scheduler.Policy, error) {
	if err := cfg.Validate(); err != nil {
		return scheduler.Policy{}, err
	}
	p := scheduler.Policy{LeaseTTL: lease, MaxAttempts: 3, Types: map[string]scheduler.TypePolicy{}, Capacities: map[string]scheduler.Estimate{}, QueueCaps: map[string]int32{}}
	for _, group := range cfg.SchedulingGroups {
		if group.TaskType == "" {
			return scheduler.Policy{}, fmt.Errorf("scheduling group %q has no task type", group.ID)
		}
		typ, ok := cfg.TaskTypes[group.TaskType]
		if !ok {
			return scheduler.Policy{}, fmt.Errorf("scheduling group %q has unknown task type %q", group.ID, group.TaskType)
		}
		defaults := scheduler.Estimate{Usage: typ.DefaultUsage}
		if typ.DefaultDurationMS != nil {
			defaults.DurationMS = *typ.DefaultDurationMS
		}
		p.Types[group.TaskType] = scheduler.TypePolicy{ResourcePoolIDs: append([]string(nil), typ.ResourcePoolIDs...), Defaults: defaults, AllowZeroCost: typ.AllowZeroCost}
		p.Capacities[group.ID] = scoringCapacity(defaults)
		if group.QueueCapacity != nil {
			p.QueueCaps[group.ID] = *group.QueueCapacity
		}
	}
	return p, nil
}
