// Package siteconfig 在命令入口把 YAML 配置转换为 Scheduler 存储层参数。
package siteconfig

import (
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/scheduler"
)

// FromConfig 转换 Scheduler YAML 配置，不修改或复制运行状态。
func FromConfig(c config.SchedulerConfig) scheduler.SiteConfig {
	out := scheduler.SiteConfig{
		FairnessWindow: c.FairnessWindow, DispatchDelayGuardMS: c.DispatchDelayGuardMS,
		EmergencyRatio: c.EmergencyRatio, UrgentSlackMS: c.UrgentSlackMS,
		EmergencyCredit: c.EmergencyCredit, EmergencyCreditLimit: c.EmergencyCreditLimit,
		Estimator: scheduler.SiteEstimator{Alpha: c.Estimator.Alpha, RatioMin: c.Estimator.RatioMin, RatioMax: c.Estimator.RatioMax},
		TaskTypes: make(map[string]scheduler.SiteTaskType, len(c.TaskTypes)),
	}
	for _, g := range c.SchedulingGroups {
		out.SchedulingGroups = append(out.SchedulingGroups, scheduler.SiteGroup{
			TaskType: g.TaskType, ID: g.ID, Name: g.Name, Weight: g.Weight,
			MaxConcurrency: g.MaxConcurrency, QueueCapacity: g.QueueCapacity, AgingAfter: g.AgingAfter,
		})
	}
	for _, p := range c.ResourcePools {
		out.ResourcePools = append(out.ResourcePools, scheduler.SiteResourcePool{
			ID: p.ID, Name: p.Name, Resource: p.Resource, Unit: p.Unit, Mode: p.Mode,
			ScopeID: p.ScopeID, Capacity: p.Capacity, Window: p.Window,
		})
	}
	for id, t := range c.TaskTypes {
		out.TaskTypes[id] = scheduler.SiteTaskType{
			ResourcePoolIDs: t.ResourcePoolIDs, DefaultDurationMS: t.DefaultDurationMS,
			DefaultUsage: t.DefaultUsage, AllowZeroCost: t.AllowZeroCost,
		}
	}
	return out
}
