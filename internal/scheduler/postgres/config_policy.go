package postgres

import (
	"errors"
	"fmt"
	"time"

	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/scheduler"
)

// PolicyFromConfig 根据 Scheduler YAML 构造进程内策略。
// 调度热路径使用这份快照，不再依赖已发布策略表读取任务类型默认用量。
func PolicyFromConfig(cfg config.SchedulerConfig, lease time.Duration) (scheduler.Policy, error) {
	if lease < time.Microsecond {
		return scheduler.Policy{}, errors.New("invalid scheduler lease duration")
	}
	if err := cfg.Validate(); err != nil {
		return scheduler.Policy{}, fmt.Errorf("invalid scheduler configuration: %w", err)
	}
	p := scheduler.Policy{LeaseTTL: lease, MaxAttempts: 3, Types: make(map[string]scheduler.TypePolicy), Capacities: make(map[string]scheduler.Estimate)}
	for _, group := range cfg.SchedulingGroups {
		kind := group.TaskType
		if kind == "" && len(cfg.TaskTypes) == 1 {
			for id := range cfg.TaskTypes {
				kind = id
			}
		}
		typ, ok := cfg.TaskTypes[kind]
		if !ok {
			return scheduler.Policy{}, fmt.Errorf("scheduling group %q has no task type", group.ID)
		}
		defaults := scheduler.Estimate{Usage: typ.DefaultUsage}
		if typ.DefaultDurationMS != nil {
			defaults.DurationMS = *typ.DefaultDurationMS
		}
		profile := scheduler.TypePolicy{ResourcePoolIDs: append([]string(nil), typ.ResourcePoolIDs...), Defaults: defaults, AllowZeroCost: typ.AllowZeroCost}
		p.Types[kind] = profile
		// 组容量用于公平排序，按配置中的组并发度折算为可执行位毫秒。
		p.Capacities[group.ID] = scheduler.Estimate{DurationMS: maxI64(1, defaults.DurationMS)}
	}
	if len(p.Types) == 0 {
		return scheduler.Policy{}, errors.New("scheduler requires task types")
	}
	return p, nil
}

func maxI64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
