package scheduler

import (
	"math"
	"slices"
	"testing"
	"time"
)

func TestExecutorPressureAndSlots(t *testing.T) {
	q := queueFor(t, policyExample(), queued("job", "a", 1))
	r := roundExample()
	r.Executors = []ExecutorState{
		sampleNode("N1", 2, 20, 30, 95, 10),
		sampleNode("N2", 4, 40, 50, 30, 20),
		sampleNode("N3", 3, 45, 50, 40, 20),
	}
	got := choose(t, q, r, "job")
	if got.ExecutorID != "N2" || math.Abs(got.Load-0.43) > 1e-12 {
		t.Fatal(got)
	}
	// 心跳尚未刷新，Core 侧新占一个位，N2 变为 44%，N3 为 43.5%。
	r.Executors[1].Occupied++
	got = choose(t, q, r, "job")
	if got.ExecutorID != "N3" || math.Abs(got.Load-0.435) > 1e-12 {
		t.Fatal(got)
	}
	r.Executors = []ExecutorState{sampleNode("z", 1, 20, 20, 20, 20), sampleNode("a", 1, 20, 20, 20, 20)}
	for range 2 {
		if got := choose(t, q, r, "job"); got.ExecutorID != "a" {
			t.Fatal(got)
		}
		slices.Reverse(r.Executors)
	}
}

func TestExecutorGuards(t *testing.T) {
	q := queueFor(t, policyExample(), queued("job", "a", 1))
	for name, change := range map[string]func(*ExecutorState){
		"disabled":          func(e *ExecutorState) { e.Enabled = false },
		"version":           func(e *ExecutorState) { e.TaskTypes = []string{"probe.v2"} },
		"cooldown":          func(e *ExecutorState) { e.CooldownUntil = epoch.Add(time.Second) },
		"missing heartbeat": func(e *ExecutorState) { e.LastHeartbeatAt = nil },
		"old heartbeat":     func(e *ExecutorState) { e.LastHeartbeatAt = new(epoch.Add(-2 * time.Minute)) },
		"missing snapshot":  func(e *ExecutorState) { e.LatestSnapshot = nil },
		"old sample":        func(e *ExecutorState) { e.LatestSnapshot.SampledAt = epoch.Add(-2 * time.Minute) },
		"foreign session":   func(e *ExecutorState) { e.SessionID = new("previous") },
		"foreign node":      func(e *ExecutorState) { e.LatestSnapshot.ExecutorID = "other" },
		"busy":              func(e *ExecutorState) { e.LatestSnapshot.State = "busy" },
		"over registered":   func(e *ExecutorState) { e.MaxConcurrency = 1; e.Occupied = 1 },
		"over reported":     func(e *ExecutorState) { e.LatestSnapshot.Capacity.Slots = new(int64(1)); e.Occupied = 2 },
		"zero slots":        func(e *ExecutorState) { e.LatestSnapshot.Capacity.Slots = new(int64(0)) },
		"missing CPU":       func(e *ExecutorState) { e.LatestSnapshot.Used.CPUMillis = nil },
		"missing memory":    func(e *ExecutorState) { e.LatestSnapshot.Used.MemoryBytes = nil },
		"missing RX":        func(e *ExecutorState) { e.LatestSnapshot.Used.RxBytesPerSec = nil },
		"missing TX":        func(e *ExecutorState) { e.LatestSnapshot.Used.TxBytesPerSec = nil },
		"missing slots":     func(e *ExecutorState) { e.LatestSnapshot.Used.Slots = nil },
		"missing capacity":  func(e *ExecutorState) { e.LatestSnapshot.Capacity.CPUMillis = nil },
		"bad capacity":      func(e *ExecutorState) { e.LatestSnapshot.Capacity.CPUMillis = new(int64(0)) },
		"bad usage":         func(e *ExecutorState) { e.LatestSnapshot.Used.MemoryBytes = new(int64(-1)) },
	} {
		t.Run(name, func(t *testing.T) {
			r := roundExample()
			change(&r.Executors[0])
			choose(t, q, r, "")
		})
	}
}

func TestWeightedLoadTieUsesFirstPeak(t *testing.T) {
	p := policyExample()
	p.Weights = LoadWeights{
		CPU:    4,
		Memory: 2,
		RX:     1,
		TX:     1,
		Slots:  1,
	}
	q := queueFor(t, p, queued("job", "a", 1))
	r := roundExample()
	r.Executors = []ExecutorState{sampleNode("n", 0, 50, 50, 0, 0)}
	if got := choose(t, q, r, "job"); math.Abs(got.Load-0.38) > 1e-12 {
		t.Fatal(got)
	}
}
