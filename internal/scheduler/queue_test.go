package scheduler

import (
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

func TestForecastAndMissingEstimate(t *testing.T) {
	p := policyExample()
	p.Capacities["a"] = Estimate{Usage: api.ResourceVector{api.HTTPRequests: 100, api.DownloadBytes: 200}}
	p.Types["probe.v1"] = TypePolicy{}
	q := queueFor(t, p)
	r := roundExample()
	v := queued("x", "a", 5)
	v.Spec.DueAt = new(epoch.Add(10500 * time.Millisecond))
	v.Spec.ExpiresAt = new(epoch.Add(time.Minute))
	keys, err := q.Upsert(v, Forecast{})
	if err != nil || !slices.Equal(keys, []string{"download_bytes", "estimated_duration_ms", "http_requests"}) {
		t.Fatal(keys, err)
	}
	choose(t, q, r, "")
	f := Forecast{
		History: Estimate{
			DurationMS: 1000,
			Usage:      api.ResourceVector{api.HTTPRequests: 2, api.DownloadBytes: 40},
		},
		DurationFactor: 1.12,
		UsageFactors:   map[string]float64{api.HTTPRequests: 1.05, api.DownloadBytes: 1.1},
	}
	v.Spec.EstimatedDurationMS = new(int64(5000))
	v.Spec.EstimatedUsage = api.ResourceVector{api.HTTPRequests: 20, api.WorkerMS: 0}
	enqueue(t, q, v, f)
	got := choose(t, q, r, "x")
	if got.Effective.DurationMS != 5600 || got.Tier != "urgent" || *got.Slack != 4900*time.Millisecond ||
		got.Effective.Usage[api.HTTPRequests] != 21 || got.Effective.Usage[api.DownloadBytes] != 44 ||
		v.Spec.EstimatedUsage[api.HTTPRequests] != 20 || *v.Spec.EstimatedDurationMS != 5000 {
		t.Fatal(got)
	}
	got.Effective.Usage[api.HTTPRequests] = 0
	if next := choose(t, q, r, "x"); next.Effective.Usage[api.HTTPRequests] != 21 {
		t.Fatal(next)
	}
	v.Spec.EstimatedDurationMS = nil
	enqueue(t, q, v, f)
	if next := choose(t, q, r, "x"); next.Effective.DurationMS != 1120 || next.Tier != "normal" {
		t.Fatal(next)
	}
	if missing, err := q.Upsert(v, Forecast{}); err != nil || len(missing) == 0 {
		t.Fatal(missing, err)
	}
	choose(t, q, r, "")
	r.Now = *v.Spec.ExpiresAt
	s, err := q.Next(r)
	if err != nil || !slices.Equal(s.Expired, []string{"x"}) || len(q.entries) > 0 {
		t.Fatal(s, err)
	}
}

func TestZeroCostAndPrecision(t *testing.T) {
	p := policyExample()
	p.Capacities["a"] = Estimate{Usage: api.ResourceVector{api.HTTPRequests: 1}}
	a, b := queued("a", "a", math.MaxInt64-1), queued("b", "a", math.MaxInt64)
	a.Spec.EstimatedUsage = api.ResourceVector{api.HTTPRequests: 1}
	b.Spec.EstimatedUsage = api.ResourceVector{api.HTTPRequests: 1}
	zero := queued("z", "a", 0)
	zero.Spec.EstimatedUsage = api.ResourceVector{api.HTTPRequests: 0}
	q := queueFor(t, p)
	if _, err := q.Upsert(zero, Forecast{}); err == nil {
		t.Fatal("accepted zero without type opt-in")
	}
	p.Types["probe.v1"] = TypePolicy{
		Defaults: Estimate{
			DurationMS: 1,
			Usage:      api.ResourceVector{api.HTTPRequests: 100},
		},
		AllowZeroCost: true,
	}
	q = queueFor(t, p, a, b, zero)
	r := roundExample()
	choose(t, q, r, "b")
	zero.Spec.ExpectedValue = 1
	enqueue(t, q, zero, Forecast{})
	choose(t, q, r, "z")
	zero.Spec.EstimatedUsage = nil
	enqueue(t, q, zero, Forecast{})
	choose(t, q, r, "b")
}

func TestEligibilityExpiryAndRemoval(t *testing.T) {
	a, b := queued("a", "a", 50), queued("b", "a", 1)
	a.Spec.EligibleAt = epoch.Add(time.Second)
	a.Spec.DueAt = new(epoch.Add(2 * time.Second))
	a.Spec.ExpiresAt = new(epoch.Add(3 * time.Second))
	b.Spec.ExpiresAt = new(epoch.Add(2 * time.Second))
	q := queueFor(t, policyExample(), a, b)
	r := roundExample()
	choose(t, q, r, "b")
	r.Now = a.Spec.EligibleAt
	choose(t, q, r, "a")
	r.Now = *a.Spec.ExpiresAt
	s, err := q.Next(r)
	if err != nil || s.Choice != nil || !slices.Equal(s.Expired, []string{"b", "a"}) {
		t.Fatal(s, err)
	}
	if again, err := q.Next(r); err != nil || len(again.Expired) > 0 {
		t.Fatal(again, err)
	}
	r.Now = epoch
	if _, err := q.Next(r); err == nil {
		t.Fatal("clock went backwards")
	}
}

func TestQueueIndexesUnderChurn(t *testing.T) {
	q := queueFor(t, policyExample())
	r := roundExample()
	rng := rand.New(rand.NewPCG(123, 789))
	for i := range 1000 {
		id := strconv.Itoa(rng.IntN(70))
		v := queued(id, "a", rng.Int64N(100))
		v.Spec.EligibleAt = r.Now.Add(time.Duration(rng.IntN(5)-2) * time.Millisecond)
		v.Spec.DueAt = new(r.Now.Add(time.Duration(500+rng.IntN(20)) * time.Millisecond))
		v.Spec.ExpiresAt = new(r.Now.Add(50 * time.Millisecond))
		switch rng.IntN(6) {
		case 0:
			v.Status = api.TaskCancelled
		case 1:
			v.Status = api.TaskSucceeded
		case 2:
			v.Spec.Group = "b"
		}
		enqueue(t, q, v, Forecast{})
		if v.Status != api.TaskQueued && q.entries[id] != nil {
			t.Fatal("stale task", id)
		}
		r.Now = r.Now.Add(time.Millisecond)
		r.Unsettled = map[string]bool{id: true}
		s, err := q.Next(r)
		if err != nil {
			t.Fatal(err)
		}
		if s.Choice != nil && i%4 == 0 {
			q.Remove(s.Choice.TaskID)
		}
		checkIndexes(t, q)
	}
	for id := range q.entries {
		q.Remove(id)
	}
	checkIndexes(t, q)
}

func checkIndexes(t *testing.T, q *Queue) {
	t.Helper()
	heaps := []*taskHeap{&q.future, &q.expiry}
	for _, g := range q.groups {
		heaps = append(heaps, &g.due, &g.waiting, &g.benefit)
	}
	for _, h := range heaps {
		for i, e := range h.items {
			if q.entries[e.id] != e || e.pos[h.order] != i || i > 0 && h.Less(i, (i-1)/2) {
				t.Fatal(h.order, i, e.id)
			}
		}
	}
	for _, e := range q.entries {
		indexes := []*taskHeap{&q.expiry, &q.future}
		if g := q.groups[e.queueKey]; g != nil {
			indexes = append(indexes, &g.due, &g.waiting, &g.benefit)
		} else if e.pos[byReady] >= 0 || e.pos[byLatest] >= 0 || e.pos[byBenefit] >= 0 {
			t.Fatal("missing group indexes", e.id, e.pos)
		}
		for _, h := range indexes {
			i := e.pos[h.order]
			if i >= 0 && (i >= h.Len() || h.items[i] != e) {
				t.Fatal(e.id, h.order, i)
			}
		}
		ready := !e.ready.After(q.now)
		if e.pos[byExpiry] < 0 || (e.pos[byFuture] >= 0) == ready || (e.pos[byReady] >= 0) != ready ||
			(e.pos[byBenefit] >= 0) != ready || (e.pos[byLatest] >= 0) != (ready && !e.latest.Before(q.now)) {
			t.Fatal(e.id, e.pos)
		}
	}
}

func TestInvalidPolicyAndUpdate(t *testing.T) {
	for _, change := range []func(*Policy){
		func(p *Policy) { p.HeartbeatTTL = 0 },
		func(p *Policy) { p.Weights.Memory = math.NaN() },
		func(p *Policy) { p.Capacities["a"] = Estimate{} },
		func(p *Policy) { p.Capacities["a"] = Estimate{Usage: api.ResourceVector{api.HTTPRequests: 0}} },
		func(p *Policy) { p.Types["probe.v1"] = TypePolicy{Defaults: Estimate{DurationMS: -1}} },
	} {
		p := policyExample()
		change(&p)
		if _, err := NewQueue(p); err == nil {
			t.Fatal(p)
		}
	}
	v := queued("x", "a", 1)
	v.Spec.EstimatedUsage = api.ResourceVector{api.WorkerMS: 1}
	q := queueFor(t, policyExample(), v)
	for _, f := range []Forecast{
		{DurationFactor: math.NaN()},
		{History: Estimate{DurationMS: -1}},
		{UsageFactors: map[string]float64{api.WorkerMS: math.MaxFloat64}},
	} {
		if _, err := q.Upsert(v, f); err == nil {
			t.Fatal(f)
		}
	}
	for _, change := range []func(*Task){
		func(t *Task) { t.ID = "" },
		func(t *Task) { t.Spec.TaskType = "unknown" },
		func(t *Task) { t.Spec.EstimatedDurationMS = new(int64(-1)) },
		func(t *Task) { t.Spec.EstimatedUsage = api.ResourceVector{api.WorkerMS: -1} },
	} {
		bad := v
		change(&bad)
		if _, err := q.Upsert(bad, Forecast{}); err == nil {
			t.Fatal(bad)
		}
	}
	choose(t, q, roundExample(), "x")
	if n, err := adjusted(1, .1); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := adjusted(math.MaxInt64, 1); n != math.MaxInt64 || err != nil {
		t.Fatal(n, err)
	}
}
