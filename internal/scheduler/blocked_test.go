package scheduler

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

func budgetExample() (Policy, Round) {
	p, r := policyExample(), roundExample()
	pf := p.Types["probe.v1"]
	pf.ResourcePoolIDs = []string{"budget"}
	p.Types["probe.v1"] = pf
	r.Executors[0].ResourcePoolIDs = []string{"budget"}
	r.Pools["budget"] = ResourcePool{ID: "budget", Mode: "window", Resource: api.HTTPRequests, Capacity: 1000, Enabled: true}
	return p, r
}

// 预算恰好用完时，显式零用量可执行。补充预算后需要立即恢复普通任务。
func TestExhaustedBudgetAndRecovery(t *testing.T) {
	for _, metric := range []string{api.HTTPRequests, api.WorkerMS, api.DownloadBytes, api.UploadBytes} {
		p, r := budgetExample()
		expensive, zero := queued("large", "a", 100), queued("free", "a", 1)
		expensive.Spec.EstimatedUsage = api.ResourceVector{metric: 7}
		zero.Spec.EstimatedUsage = api.ResourceVector{metric: 0}
		q := queueFor(t, p, expensive, zero)
		pool := r.Pools["budget"]
		pool.Resource = metric
		pool.Reserved = pool.Capacity
		r.Pools["budget"] = pool
		choose(t, q, r, "free")
		if q.entries["large"].rejected != 0 {
			t.Fatal("scanned blocked partition", metric)
		}
		pool.Reserved -= 7
		r.Pools["budget"] = pool
		choose(t, q, r, "large")
		pool.CooldownUntil = new(r.Now.Add(time.Second))
		r.Pools["budget"] = pool
		choose(t, q, r, "")
		r.Now = *pool.CooldownUntil
		choose(t, q, r, "large")
	}
}

func TestPartialBudgetFindsDeepCandidate(t *testing.T) {
	p, r := budgetExample()
	q := queueFor(t, p)
	for i := range 1024 {
		v := queued(strconv.Itoa(i), "a", int64(i+2))
		v.Spec.EstimatedUsage = api.ResourceVector{api.HTTPRequests: 2}
		enqueue(t, q, v, Forecast{})
	}
	cheap := queued("cheap", "a", 1)
	cheap.Spec.EstimatedUsage = api.ResourceVector{api.HTTPRequests: 1}
	enqueue(t, q, cheap, Forecast{})
	pool := r.Pools["budget"]
	pool.Consumed = pool.Capacity - 1
	r.Pools["budget"] = pool
	choose(t, q, r, "cheap")
	pool.Consumed--
	r.Pools["budget"] = pool
	choose(t, q, r, "1023")
	r.Unsettled = map[string]bool{"1023": true}
	choose(t, q, r, "1022")
}

func TestPartitionTierOrdering(t *testing.T) {
	p, r := budgetExample()
	p.Types["other.v1"] = TypePolicy{Defaults: Estimate{DurationMS: 500}}
	r.Executors[0].TaskTypes = append(r.Executors[0].TaskTypes, "other.v1")
	a, b := queued("high", "a", 100), queued("low", "a", 1)
	a.Spec.EstimatedUsage = api.ResourceVector{api.HTTPRequests: 1}
	b.Spec.TaskType = "other.v1"
	q := queueFor(t, p, a, b)
	choose(t, q, r, "high")
	b.CreatedAt = epoch.Add(-time.Minute)
	b.Spec.EligibleAt = b.CreatedAt
	enqueue(t, q, b, Forecast{})
	if c := choose(t, q, r, "low"); c.Tier != TierAging {
		t.Fatal(c)
	}
	a.CreatedAt = b.CreatedAt.Add(-time.Second)
	a.Spec.EligibleAt = a.CreatedAt
	enqueue(t, q, a, Forecast{})
	choose(t, q, r, "high")
	b.Spec.DueAt = new(epoch.Add(2 * time.Second))
	enqueue(t, q, b, Forecast{})
	if c := choose(t, q, r, "low"); c.Tier != TierUrgent {
		t.Fatal(c)
	}
	a.Spec.DueAt = new(epoch.Add(time.Second))
	enqueue(t, q, a, Forecast{})
	choose(t, q, r, "high")
	for _, status := range []api.TaskStatus{api.TaskLeased, api.TaskRunning} {
		a.Status = status
		enqueue(t, q, a, Forecast{})
		choose(t, q, r, "low")
		a.Status = api.TaskQueued
		enqueue(t, q, a, Forecast{})
	}
}

func TestBoundedMissingAcrossHeaps(t *testing.T) {
	p, r := budgetExample()
	q := queueFor(t, p)
	for i := range maxMissingSamples + 1 {
		v := queued(strconv.Itoa(i), "a", 1)
		v.Spec.DueAt = new(epoch.Add(time.Second))
		v.CreatedAt = epoch.Add(-time.Minute)
		v.Spec.EligibleAt = v.CreatedAt
		enqueue(t, q, v, Forecast{})
	}
	got, err := q.Next(r)
	if err != nil || got.Choice != nil || !got.MissingTruncated || len(got.Missing) != maxMissingSamples {
		t.Fatal(got, err)
	}
	q.Remove("0")
	got, err = q.Next(r)
	if err != nil || got.MissingTruncated || len(got.Missing) != maxMissingSamples {
		t.Fatal(got, err)
	}
}

func TestSchedulingErrors(t *testing.T) {
	p, r := policyExample(), roundExample()
	v := queued("x", "a", 1)
	q := queueFor(t, p, v)
	choose(t, q, r, "x")
	for _, tc := range []struct {
		edit  func(*Task)
		want  error
		field string
	}{
		{func(v *Task) { v.Spec.TaskType = "unknown.v1" }, ErrUnknownTaskType, "unknown.v1"},
		{func(v *Task) { v.Spec.Group = "bad-group" }, ErrUnknownGroup, "bad-group"},
		{func(v *Task) { v.Spec.ExpectedValue = -1 }, ErrNegativeValue, "negative"},
		{func(v *Task) { v.CreatedAt = time.Time{} }, ErrInvalidTaskTime, "created_at"},
		{func(v *Task) { v.Spec.EligibleAt = time.Time{} }, ErrInvalidTaskTime, "eligible_at"},
		{func(v *Task) { v.Spec.DueAt = new(time.Time) }, ErrInvalidTaskTime, "due_at"},
		{func(v *Task) { v.Spec.ExpiresAt = new(time.Time) }, ErrInvalidTaskTime, "expires_at"},
	} {
		bad := v
		tc.edit(&bad)
		if _, err := q.Upsert(bad, Forecast{}); !errors.Is(err, tc.want) || !strings.Contains(err.Error(), tc.field) {
			t.Fatal(tc.field, err)
		}
		if tc.field != "created_at" {
			if err := p.ValidateSpec(bad.Spec); !errors.Is(err, tc.want) {
				t.Fatal(tc.field, err)
			}
		}
	}
	choose(t, q, r, "x")
	r.Now = time.Time{}
	if _, err := q.Next(r); !errors.Is(err, ErrInvalidClock) {
		t.Fatal(err)
	}
	r.Now = epoch.Add(-time.Second)
	if _, err := q.Next(r); !errors.Is(err, ErrClockRollback) {
		t.Fatal(err)
	}
	r.Now = epoch
	r.State.EmergencyCredit = -1
	if _, err := q.Next(r); !errors.Is(err, ErrEmergencyPolicy) {
		t.Fatal(err)
	}
}

// 用独立的任意精度结果交叉验证极值、近似平局和多资源占比。
func TestDensityAgainstRational(t *testing.T) {
	rng := rand.New(rand.NewPCG(42, 123))
	scoreOf := func(value, n, cap int64) (density, *big.Rat) {
		x, y := rng.Int64(), rng.Int64()|1
		cost := Estimate{DurationMS: 1, Usage: api.ResourceVector{api.HTTPRequests: n, api.DownloadBytes: x}}
		capacity := Estimate{Usage: api.ResourceVector{api.HTTPRequests: cap, api.DownloadBytes: y}}
		d, missing, err := score(value, cost, capacity, false)
		if err != nil || len(missing) != 0 {
			t.Fatal(missing, err)
		}
		peak, other := big.NewRat(n, cap), big.NewRat(x, y)
		if peak.Cmp(other) < 0 {
			peak = other
		}
		return d, new(big.Rat).Quo(big.NewRat(value, 1), peak)
	}
	a, ref := scoreOf(math.MaxInt64, math.MaxInt64, math.MaxInt64)
	for range 2000 {
		b, want := scoreOf(rng.Int64(), rng.Int64()|1, rng.Int64()|1)
		if a.compare(b) != ref.Cmp(want) {
			t.Fatal(a, b, ref, want)
		}
		a, ref = b, want
	}
}

func BenchmarkQueueNext(b *testing.B) {
	for _, mode := range []string{"ready", "exhausted", "partial"} {
		for _, n := range []int{1000, 10000, 100000} {
			b.Run(fmt.Sprintf("%s/%d", mode, n), func(b *testing.B) {
				p, r := budgetExample()
				pool := r.Pools["budget"]
				switch mode {
				case "exhausted":
					pool.Consumed = pool.Capacity
				case "partial":
					pool.Consumed = pool.Capacity - 1
				}
				r.Pools["budget"] = pool
				q, err := NewQueue(p)
				if err != nil {
					b.Fatal(err)
				}
				for i := range n {
					task := queued(strconv.Itoa(i), "a", int64(i%100+1))
					task.Spec.EstimatedUsage = api.ResourceVector{api.HTTPRequests: 2}
					if _, err = q.Upsert(task, Forecast{}); err != nil {
						b.Fatal(err)
					}
				}
				if _, err = q.Next(r); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				for b.Loop() {
					if got, err := q.Next(r); err != nil || (got.Choice != nil) != (mode == "ready") {
						b.Fatal(got, err)
					}
				}
			})
		}
	}
}
