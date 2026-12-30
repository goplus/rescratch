package collect

import (
	"testing"
	"time"
)

func TestApplyExecutorLimitsConfiguresCollector(t *testing.T) {
	worker := &Worker{collector: Collector{}}
	budget := 3 * time.Second
	worker.ApplyExecutorLimits(budget, 7)
	if worker.ProjectBudget != budget || worker.AssetWorkers != 7 {
		t.Fatalf("worker limits = %v, %d", worker.ProjectBudget, worker.AssetWorkers)
	}
	if worker.collector.ProjectBudget != budget || worker.collector.AssetWorkers != 7 {
		t.Fatalf("collector limits = %v, %d", worker.collector.ProjectBudget, worker.collector.AssetWorkers)
	}
	if cap(worker.collector.bodySlots) != 7 || cap(worker.collector.assetSlots) != 7 {
		t.Fatalf("collector asset slots = %v", worker.collector.assetSlots)
	}
}

func TestApplyExecutorLimitsUsesDefaultAssetConcurrency(t *testing.T) {
	worker := &Worker{collector: Collector{}}
	worker.ApplyExecutorLimits(0, 0)
	if worker.collector.assetSlots == nil || cap(worker.collector.assetSlots) != assetConcurrency {
		t.Fatalf("default collector asset slots = %v", worker.collector.assetSlots)
	}
}
