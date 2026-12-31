package postgres

import (
	"testing"
	"time"

	"github.com/goplus/rescratch/config"
)

func TestPolicyFromConfigUsesConfiguredGroups(t *testing.T) {
	cfg := config.SchedulerConfig{
		SchedulingGroups: []config.SchedulingGroup{
			{ID: "scratch-discovery", TaskType: "scratch.project.collect.v1", Weight: 90, MaxConcurrency: 10, AgingAfter: durationPtr(time.Minute)},
			{ID: "scratch-refresh", TaskType: "scratch.project.collect.v1", Weight: 5, MaxConcurrency: 2, AgingAfter: durationPtr(time.Minute)},
			{ID: "scratch-rescan", TaskType: "scratch.project.collect.v1", Weight: 5, MaxConcurrency: 2, AgingAfter: durationPtr(time.Minute)},
		},
		ResourcePools:  []config.ResourcePool{{ID: "slots", Resource: "slots", Unit: "task", Mode: "concurrency", ScopeID: "all", Capacity: 12}},
		TaskTypes:      map[string]config.TaskType{"scratch.project.collect.v1": {ResourcePoolIDs: []string{"slots"}, DefaultUsage: map[string]int64{"worker_ms": 100}, DefaultDurationMS: ptr(100)}},
		FairnessWindow: time.Hour, EmergencyRatio: .05, EmergencyCredit: 1, EmergencyCreditLimit: 19,
		Estimator:  config.Estimator{Alpha: .2, RatioMin: .25, RatioMax: 4},
		ReadyQueue: config.ReadyQueueConfig{LowWatermark: 1, TargetWatermark: 2, BatchSize: 1, MaxSize: 2},
	}
	p, err := PolicyFromConfig(cfg, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Types) != 1 || len(p.Capacities) != 3 {
		t.Fatalf("unexpected policy: %#v", p)
	}
	if p.Types["scratch.project.collect.v1"].Defaults.DurationMS != 100 {
		t.Fatal("配置的默认耗时没有进入策略")
	}
	if p.Capacities["scratch-discovery"].Usage["worker_ms"] != 100 {
		t.Fatal("组容量应保留默认用量")
	}
}

func TestPolicyFromConfigRejectsMissingTaskType(t *testing.T) {
	cfg := config.SchedulerConfig{SchedulingGroups: []config.SchedulingGroup{{ID: "g", Weight: 1, MaxConcurrency: 1}}, FairnessWindow: time.Hour,
		EmergencyRatio: .05, EmergencyCreditLimit: 1, Estimator: config.Estimator{Alpha: .2, RatioMin: .25, RatioMax: 4}, ReadyQueue: config.ReadyQueueConfig{LowWatermark: 1, TargetWatermark: 1, BatchSize: 1, MaxSize: 1}}
	if _, err := PolicyFromConfig(cfg, time.Minute); err == nil {
		t.Fatal("缺少任务类型时不应成功")
	}
}

func ptr(v int64) *int64 { return &v }

func durationPtr(v time.Duration) *time.Duration { return &v }
