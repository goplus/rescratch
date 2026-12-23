package scheduler

import (
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

var epoch = time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)

func policyExample() Policy {
	return Policy{
		Capacities: map[string]Estimate{
			"a": {DurationMS: 10000},
			"b": {DurationMS: 10000},
		},
		Types:        map[string]TypePolicy{"probe.v1": {Defaults: Estimate{DurationMS: 500}}},
		HeartbeatTTL: time.Minute,
	}
}

func sampleNode(id string, occupied int, cpu, mem, rx, tx int64) ExecutorState {
	return ExecutorState{
		Occupied: occupied,
		Executor: Executor{
			ID:              id,
			TaskTypes:       []string{"probe.v1"},
			Enabled:         true,
			MaxConcurrency:  10,
			SessionID:       new("current"),
			LastHeartbeatAt: new(epoch),
			LatestSnapshot: &api.ExecutorSnapshot{
				ExecutorID: id,
				SessionID:  "current",
				Sequence:   1,
				State:      "ready",
				Capacity: api.ExecutorResources{
					CPUMillis:     new(int64(100)),
					MemoryBytes:   new(int64(100)),
					RxBytesPerSec: new(int64(100)),
					TxBytesPerSec: new(int64(100)),
					Slots:         new(int64(10)),
				},
				Used: api.ExecutorResources{
					CPUMillis:     new(cpu),
					MemoryBytes:   new(mem),
					RxBytesPerSec: new(rx),
					TxBytesPerSec: new(tx),
					Slots:         new(int64(occupied)),
				},
				SampledAt:      epoch,
				SampleWindowMS: 1000,
			},
		},
	}
}

func group(id string, w, c, reserved int64) GroupState {
	return GroupState{SchedulingGroup: SchedulingGroup{
		ID:                    id,
		Enabled:               true,
		MaxConcurrency:        10,
		AgingAfterMS:          60000,
		BillingResource:       "slot_ms",
		Weight:                w,
		FairnessSettledUsage:  c,
		FairnessReservedUsage: reserved,
	}}
}

func roundExample() Round {
	return Round{
		Now: epoch,
		State: SchedulerState{
			EmergencyRatio:       .05,
			EmergencyCredit:      1,
			EmergencyCreditLimit: 19,
			UrgentSlackMS:        5000,
		},
		Groups:    map[string]GroupState{"a": group("a", 8, 72000, 4000), "b": group("b", 2, 14000, 10000)},
		Pools:     map[string]ResourcePool{},
		Executors: []ExecutorState{sampleNode("n", 0, 10, 20, 10, 5)},
	}
}

func queued(id, g string, value int64) Task {
	return Task{
		ID:        id,
		Status:    api.TaskQueued,
		CreatedAt: epoch,
		Spec: api.TaskSpec{
			TaskType:      "probe.v1",
			Group:         g,
			EligibleAt:    epoch,
			ExpectedValue: value,
		},
	}
}

func queueFor(t *testing.T, p Policy, items ...Task) *Queue {
	t.Helper()
	q, err := NewQueue(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range items {
		enqueue(t, q, v, Forecast{})
	}
	return q
}

func enqueue(t *testing.T, q *Queue, v Task, f Forecast) {
	t.Helper()
	if missing, err := q.Upsert(v, f); err != nil || len(missing) != 0 {
		t.Fatalf("%s: missing %v, err %v", v.ID, missing, err)
	}
}

func choose(t *testing.T, q *Queue, r Round, want string) *Choice {
	t.Helper()
	s, err := q.Next(r)
	if err != nil {
		t.Fatal(err)
	}
	if want == "" && s.Choice == nil {
		return nil
	}
	if s.Choice == nil || s.Choice.TaskID != want {
		t.Fatalf("want %q, got %+v, missing %v", want, s.Choice, s.Missing)
	}
	return s.Choice
}

func TestFairProgressAndReadiness(t *testing.T) {
	q := queueFor(t, policyExample(), queued("x", "a", 1), queued("y", "b", 100))
	r := roundExample()
	choose(t, q, r, "x")
	r.Groups["b"] = group("b", 2, 14000, 0)
	choose(t, q, r, "y")
	r.Groups["b"] = group("b", 1, 14000, 0)
	choose(t, q, r, "x")
	r.Unsettled = map[string]bool{"x": true}
	choose(t, q, r, "y")
	delete(r.Unsettled, "x")
	for _, change := range []func(*GroupState){
		func(g *GroupState) { g.Enabled = false },
		func(g *GroupState) { g.Occupied = int(g.MaxConcurrency) },
		func(g *GroupState) { g.Weight = 0 },
		func(g *GroupState) { g.BillingResource = "worker_ms" },
	} {
		g := group("a", 8, 72000, 4000)
		change(&g)
		r.Groups["a"] = g
		choose(t, q, r, "y")
	}
	// 相差一个执行位毫秒，和与交叉乘积都可能超过有符号 64 位。
	r.Groups["a"] = group("a", math.MaxInt64, math.MaxInt64, math.MaxInt64)
	r.Groups["b"] = group("b", math.MaxInt64, math.MaxInt64, math.MaxInt64-1)
	choose(t, q, r, "y")
	r.Groups["a"] = group("a", 1, 2, 0)
	choose(t, q, r, "y")
	r.Groups["b"] = group("b", 2, 4, 0)
	for range 40 {
		choose(t, q, r, "x")
	}
}

func TestCreditOnlyAfterSuccessfulCrossGroupChoice(t *testing.T) {
	a := queued("A", "a", 1)
	c := queued("C", "b", 1)
	c.Spec.EstimatedDurationMS = new(int64(5000))
	c.Spec.DueAt = new(epoch.Add(8 * time.Second))
	q := queueFor(t, policyExample(), a, c)
	for _, tc := range []struct {
		p             float64
		period, jumps int
	}{
		{.05, 20, 5}, {.1, 10, 10}, {.25, 4, 25}, {.15, 7, 15}, {0, 0, 0},
	} {
		r := roundExample()
		r.State.EmergencyRatio = tc.p
		jumps := 0
		for i := range 100 {
			// 模拟同样的队列一直积压，只提交新计数，公平进度保持不变。
			want := "A"
			if tc.period > 0 && i%tc.period == 0 {
				want = "C"
				jumps++
			}
			c := choose(t, q, r, want)
			if c.Jump != (want == "C") || !reflect.DeepEqual(c, choose(t, q, r, want)) {
				t.Fatalf("round %d: %+v", i, c)
			}
			r.State = c.NextState
		}
		if jumps != tc.jumps {
			t.Fatal(jumps)
		}
	}
	r := roundExample()
	r.Groups["b"] = group("b", 2, 0, 0)
	got := choose(t, q, r, "C")
	if got.Jump || got.NextState.EmergencyCredit != 1 || got.NextState.NormalDispatchCount != 1 {
		t.Fatal(got)
	}
	r.State.NormalDispatchCount = 18
	r.State.EmergencyCredit = 19
	got = choose(t, q, r, "C")
	if got.NextState.EmergencyCredit != 19 || got.NextState.NormalDispatchCount != 0 {
		t.Fatal(got)
	}
}

func TestSlackBoundaries(t *testing.T) {
	a := queued("normal", "a", 80)
	b := queued("deadline", "b", 1)
	b.Spec.DueAt = new(epoch.Add(5500 * time.Millisecond))
	q := queueFor(t, policyExample(), a, b)
	r := roundExample()
	choose(t, q, r, "normal") // Slack 与临期线相等
	r.State.EmergencyCredit = 19
	c := choose(t, q, r, "deadline")
	if !c.Jump || *c.Slack != 5*time.Second || c.NextState.EmergencyCredit != 18 {
		t.Fatal(c)
	}
	r.State.EmergencyCredit = 1
	r.State.DispatchDelayGuardMS = 5000
	c = choose(t, q, r, "deadline")
	if *c.Slack != 0 || c.Tier != "urgent" {
		t.Fatal(c)
	}
	r.State.DispatchDelayGuardMS++
	choose(t, q, r, "normal")
	r.State.DispatchDelayGuardMS--
	choose(t, q, r, "deadline")
	r.Now = epoch.Add(5500 * time.Millisecond)
	r.State.DispatchDelayGuardMS = 0
	r.State.EmergencyCredit = 19
	choose(t, q, r, "normal")
	q.Remove("normal")
	c = choose(t, q, r, "deadline")
	if c.Tier != "normal" || *c.Slack != -500*time.Millisecond || c.Jump {
		t.Fatal(c)
	}
}

func TestDensityAgingAndDeadline(t *testing.T) {
	p := policyExample()
	p.Capacities["a"] = Estimate{
		DurationMS: 10000,
		Usage:      api.ResourceVector{api.HTTPRequests: 20, api.DownloadBytes: 200 * 1024},
	}
	makeTask := func(id string, value, ms, requests, kib int64, wait time.Duration) Task {
		v := queued(id, "a", value)
		v.CreatedAt = epoch.Add(-2 * time.Minute)
		v.Spec.EligibleAt = epoch.Add(-wait)
		v.Spec.EstimatedDurationMS = &ms
		v.Spec.EstimatedUsage = api.ResourceVector{api.HTTPRequests: requests, api.DownloadBytes: kib * 1024}
		return v
	}
	a := makeTask("A1", 8, 500, 1, 10, 8*time.Second)
	b := makeTask("A2", 12, 500, 1, 40, 3*time.Second)
	c := makeTask("A3", 6, 1000, 4, 10, 59*time.Second)
	q := queueFor(t, p, c, b, a)
	r := roundExample()
	if got := choose(t, q, r, "A1"); got.Tier != "normal" {
		t.Fatal(got)
	}
	r.Now = r.Now.Add(time.Second)
	if got := choose(t, q, r, "A3"); got.Tier != "aging" {
		t.Fatal(got)
	}
	b.Spec.DueAt = new(r.Now.Add(3 * time.Second))
	enqueue(t, q, b, Forecast{})
	if got := choose(t, q, r, "A2"); got.Jump || got.Tier != "urgent" {
		t.Fatal(got)
	}
	r.Now = r.Now.Add(3 * time.Second)
	choose(t, q, r, "A3")
}

func TestPoolGuardsAndUnblocking(t *testing.T) {
	p := policyExample()
	ids := []string{"site", "daily", "parallel"}
	p.Types["probe.v1"] = TypePolicy{
		ResourcePoolIDs: ids,
		Defaults:        Estimate{DurationMS: 1000},
	}
	high, low := queued("high", "a", 100), queued("low", "a", 1)
	high.Spec.EstimatedUsage = api.ResourceVector{api.HTTPRequests: 51}
	high.Spec.DueAt = new(epoch.Add(2 * time.Second))
	low.Spec.EstimatedUsage = api.ResourceVector{api.HTTPRequests: 30}
	q := queueFor(t, p, high, low)
	r := roundExample()
	r.Executors[0].ResourcePoolIDs = slices.Clone(ids)
	rate := ResourcePool{
		Mode:     "rate",
		Capacity: 1,
		Enabled:  true,
	}
	daily := ResourcePool{
		Mode:     "window",
		Resource: api.HTTPRequests,
		Capacity: 100,
		Consumed: 30,
		Reserved: 40,
		Enabled:  true,
	}
	parallel := ResourcePool{
		Mode:     "concurrency",
		Capacity: 1,
		Enabled:  true,
	}
	r.Pools["site"] = rate
	r.Pools["daily"] = daily
	r.Pools["parallel"] = parallel
	choose(t, q, r, "low")
	daily.Reserved = 0
	r.Pools["daily"] = daily
	choose(t, q, r, "high")
	for _, change := range []func(*ResourcePool){
		func(v *ResourcePool) { v.Enabled = false },
		func(v *ResourcePool) { v.Mode = "other" },
		func(v *ResourcePool) { v.WindowEndsAt = new(epoch) },
		func(v *ResourcePool) { v.WindowStartedAt = new(epoch.Add(time.Second)) },
		func(v *ResourcePool) { v.Consumed = math.MaxInt64; v.Reserved = math.MaxInt64 },
	} {
		d := daily
		change(&d)
		r.Pools["daily"] = d
		choose(t, q, r, "")
	}
	r.Pools["daily"] = daily
	rate.CooldownUntil = new(epoch.Add(time.Second))
	r.Pools["site"] = rate
	choose(t, q, r, "")
	r.Now = r.Now.Add(time.Second)
	choose(t, q, r, "high")
	parallel.Reserved = 1
	r.Pools["parallel"] = parallel
	choose(t, q, r, "")
	delete(r.Pools, "parallel")
	choose(t, q, r, "")
	parallel.Reserved = 0
	r.Pools["parallel"] = parallel
	r.Executors[0].ResourcePoolIDs = ids[:1]
	choose(t, q, r, "")
	r.Executors[0].ResourcePoolIDs = ids
	high.Spec.EstimatedUsage = nil
	enqueue(t, q, high, Forecast{})
	got, err := q.Next(r)
	if err != nil || !slices.Equal(got.Missing["high"], []string{api.HTTPRequests}) || got.Choice.TaskID != "low" {
		t.Fatal(got, err)
	}
}

// #137 的两个组竞争 100 秒执行位时间。单条任务耗时相差十倍。
func TestWeightedSlotTime(t *testing.T) {
	a, b := queued("fast", "a", 1), queued("slow", "b", 1)
	b.Spec.EstimatedDurationMS = new(int64(5000))
	q := queueFor(t, policyExample(), a, b)
	r := roundExample()
	r.Groups["a"] = group("a", 8, 0, 0)
	r.Groups["b"] = group("b", 2, 0, 0)
	counts := map[string]int{}
	for range 164 {
		s, err := q.Next(r)
		if err != nil || s.Choice == nil {
			t.Fatal(s, err)
		}
		id := s.Choice.GroupID
		counts[id]++
		g := r.Groups[id]
		g.FairnessSettledUsage += s.Choice.Effective.DurationMS
		r.Groups[id] = g
	}
	if counts["a"] != 160 || counts["b"] != 4 {
		t.Fatal(counts)
	}
}

func TestEarliestAcrossGroupsAndFullCredit(t *testing.T) {
	a := queued("a", "a", 1)
	b := queued("b", "b", 1)
	a.Spec.DueAt = new(epoch.Add(2 * time.Second))
	b.Spec.DueAt = new(epoch.Add(3 * time.Second))
	q := queueFor(t, policyExample(), b, a)
	r := roundExample()
	if c := choose(t, q, r, "a"); c.Jump || c.NextState.EmergencyCredit != 1 {
		t.Fatal(c)
	}
	b.Spec.DueAt = new(epoch.Add(time.Second))
	enqueue(t, q, b, Forecast{})
	if c := choose(t, q, r, "b"); !c.Jump || c.NextState.EmergencyCredit != 0 {
		t.Fatal(c)
	}
	r.State.EmergencyCredit = 0
	choose(t, q, r, "a")
	r.State.EmergencyCredit = 19
	b.Spec.DueAt = new(epoch.Add(20 * time.Second))
	a.Spec.DueAt = nil
	enqueue(t, q, a, Forecast{})
	enqueue(t, q, b, Forecast{})
	if c := choose(t, q, r, "b"); !c.Jump || c.Tier != TierNormal {
		t.Fatal(c)
	}
	r.State.EmergencyRatio = .8
	r.State.EmergencyCredit = 0
	if c := choose(t, q, r, "a"); c.NextState.EmergencyCredit != 4 {
		t.Fatal(c)
	}
	r.State.EmergencyRatio = math.SmallestNonzeroFloat64
	if c := choose(t, q, r, "a"); c.NextState.NormalDispatchCount != 1 {
		t.Fatal(c)
	}
}

func TestLimitsAndInvalidInputs(t *testing.T) {
	p := policyExample()
	p.MaxPressure = .9
	v := queued("job", "a", 1)
	q := queueFor(t, p, v)
	r := roundExample()
	r.Executors[0].LatestSnapshot.Used.CPUMillis = new(int64(91))
	choose(t, q, r, "")
	r.Executors[0].LatestSnapshot.Used.CPUMillis = new(int64(90))
	choose(t, q, r, "job")
	r.Executors = nil
	choose(t, q, r, "")
	p.MaxPressure = math.NaN()
	if _, err := NewQueue(p); err == nil {
		t.Fatal("accepted invalid pressure")
	}
	v.CreatedAt = epoch.Add(time.Second)
	v.Spec.EligibleAt = epoch.Add(-2 * time.Minute)
	enqueue(t, q, v, Forecast{})
	r = roundExample()
	choose(t, q, r, "")
	r.Now = v.CreatedAt
	if c := choose(t, q, r, "job"); c.Tier != TierNormal {
		t.Fatal(c)
	}
}
