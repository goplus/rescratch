package postgres

import (
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"sync"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

func reserveOne(t testing.TB, c *Core) *scheduler.Delivery {
	t.Helper()
	d, err := c.Reserve(t.Context())
	if err != nil || d == nil || d.Dispatch.LeaseExpiresAt == nil {
		t.Fatal(d, err)
	}
	return d
}

func reportFor(d *scheduler.Delivery, state api.AttemptStatus, seq, requests, ms int64) api.ExecutionReport {
	return api.ExecutionReport{
		DispatchID: d.Dispatch.DispatchID, LeaseID: d.Dispatch.LeaseID, SessionID: d.Target.SessionID,
		State: state, Sequence: seq, ActualUsage: api.ResourceVector{api.HTTPRequests: requests}, DurationMS: &ms,
	}
}

func expectBalance(t *testing.T, c *Core, reserved, consumed, inFlight, settled int64) {
	t.Helper()
	ctx := t.Context()
	s := Store{DB: c.db}
	pool, err := s.Pool(ctx, "scratch-daily")
	if err != nil || pool.Reserved != reserved || pool.Consumed != consumed {
		t.Fatal(pool, err)
	}
	slots, err := s.Pool(ctx, "scratch-projects")
	if err != nil || slots.Reserved != inFlight {
		t.Fatal(slots, err)
	}
	g, err := s.Group(ctx, "scratch-discovery")
	if err != nil || g.FairnessSettledUsage != settled || g.FairnessReservedUsage != 500*inFlight {
		t.Fatal(g, err)
	}
}

func expectEstimate(t *testing.T, c *Core, metric string, count int, value float64) {
	t.Helper()
	var n int
	var estimate float64
	err := c.db.QueryRowContext(t.Context(), `SELECT sample_count,estimate FROM scheduler.estimator_states WHERE metric=$1`, metric).Scan(&n, &estimate)
	if err != nil || n != count || math.Abs(estimate-value) > 1e-9 {
		t.Fatal(metric, n, estimate, err)
	}
}

func TestConcurrentSettlementAndRetry(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	ready(t, c)
	s := specFor("retry")
	s.EstimatedDurationMS = new(int64(500))
	ref, err := site.SubmitTask(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	d := reserveOne(t, c)
	progress := reportFor(d, "running", 2, 3, 10)
	progress.Checkpoint = json.RawMessage(`{"cursor":5}`)
	progress.CheckpointVersion = 2
	if err = c.Report(ctx, progress); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, c, 4, 3, 1, 0)
	for _, mutate := range []func(*api.ExecutionReport){
		func(r *api.ExecutionReport) { r.Sequence = 2 },
		func(r *api.ExecutionReport) { r.Sequence = 1 },
		func(r *api.ExecutionReport) { r.SessionID = "old" },
		func(r *api.ExecutionReport) { r.LeaseID = "old" },
		func(r *api.ExecutionReport) { r.State = "accepted" },
		func(r *api.ExecutionReport) { r.ActualUsage = nil },
		func(r *api.ExecutionReport) { r.ActualUsage[api.HTTPRequests] = 2 },
		func(r *api.ExecutionReport) { r.DurationMS = new(int64(1)) },
		func(r *api.ExecutionReport) { r.CheckpointVersion = 1 },
		func(r *api.ExecutionReport) { r.Checkpoint = json.RawMessage(`{"cursor":6}`) },
	} {
		r := reportFor(d, "running", 3, 4, 11)
		r.Checkpoint, r.CheckpointVersion = progress.Checkpoint, 2
		mutate(&r)
		if err = c.Report(ctx, r); !errors.Is(err, ErrStaleReport) {
			t.Fatal(r, err)
		}
	}
	failed := reportFor(d, "failed", 3, 5, 100)
	failed.ErrorCode = "TEMPORARY"
	failed.RetryAt = new(dbNow(t, c).Add(-time.Second))
	if err = c.Report(ctx, failed); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, c, 0, 5, 0, 100)
	next := reserveOne(t, c)
	if next.Dispatch.DispatchID == d.Dispatch.DispatchID || next.Dispatch.TaskID != ref.TaskID ||
		next.Dispatch.CheckpointVersion != 2 || string(next.Dispatch.Checkpoint) != `{"cursor": 5}` {
		t.Fatal(next)
	}
	done := reportFor(next, "succeeded", 1, 14, 700)
	done.ActualUsage[api.WorkerMS] = 2200
	done.ResultRef = "executor/results/1"
	done.Result = json.RawMessage(`{"item":1}`)
	var wg sync.WaitGroup
	var results [8]error
	for i := range results {
		wg.Go(func() { results[i] = c.Report(ctx, done) })
	}
	wg.Wait()
	wins := 0
	for _, err = range results {
		if err == nil {
			wins++
		} else if !errors.Is(err, ErrStaleReport) {
			t.Fatal(err)
		}
	}
	if wins != 1 {
		t.Fatal(wins)
	}
	done.Sequence++
	if err = c.Report(ctx, done); !errors.Is(err, ErrStaleReport) {
		t.Fatal(err)
	}
	expectBalance(t, c, 0, 19, 0, 800)
	var count int
	if err := c.db.QueryRowContext(ctx, "SELECT count(*) FROM scheduler.estimator_states WHERE scope_type='task_type'").Scan(&count); err != nil || count != 0 {
		t.Fatal("resumed work changed full task estimates", count, err)
	}
	task, err := site.GetTask(ctx, ref.TaskID)
	if err != nil || task.Status != api.TaskSucceeded || task.ActualDurationMS == nil || *task.ActualDurationMS != 700 ||
		task.ActualUsage[api.HTTPRequests] != 19 || task.ActualUsage[api.WorkerMS] != 2200 || len(task.Facts) == 0 || task.ResultRef != done.ResultRef {
		t.Fatal(task, err)
	}
	verifyEvents(t, site, "task_submitted", "attempt_dispatched", "attempt_running", "attempt_failed", "attempt_dispatched", "task_succeeded")
	page, err := site.WatchEvents(ctx, api.EventCursor{SubscriptionID: "updates"})
	if err != nil || !reflect.DeepEqual(task.TaskResult, page.Events[len(page.Events)-1].TaskResult) {
		t.Fatal(page, err)
	}
}

func TestFeedbackRollbackCooldownAndRetryLimit(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	ready(t, c)
	ref := submit(t, site, "budget")
	d := reserveOne(t, c)
	r := reportFor(d, "failed", 1, 8, 30)
	r.ErrorCode = "RATE_LIMITED"
	r.ScopeID = "other"
	r.RetryAt = new(dbNow(t, c).Add(time.Hour))
	if err := c.Report(ctx, r); !errors.Is(err, ErrInvalidReport) {
		t.Fatal(err)
	}
	expectBalance(t, c, 7, 0, 1, 0)
	r.ScopeID = "scratch-api"
	if err := c.Report(ctx, r); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, c, 0, 8, 0, 30)
	pool, err := (Store{DB: c.db}).Pool(ctx, "scratch-rps")
	if err != nil || pool.CooldownUntil == nil {
		t.Fatal(pool, err)
	}
	if _, err = c.db.ExecContext(ctx, `UPDATE scheduler.resource_pools SET cooldown_until=NULL`); err != nil {
		t.Fatal(err)
	}
	if d, err := c.Reserve(ctx); err != nil || d != nil {
		t.Fatal(d, err)
	}
	if _, err = c.db.ExecContext(ctx, `UPDATE scheduler.tasks SET retry_at=now()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	// 模拟重启重新装载，原始 eligible_at 不被退避改写。
	other, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		next := reserveOne(t, other)
		if next.Dispatch.Checkpoint != nil {
			t.Fatal(next.Dispatch)
		}
		fail := reportFor(next, "failed", 1, 3, 2)
		fail.ErrorCode = "RUN_ACTIVE"
		fail.RetryAt = new(dbNow(t, c).Add(-time.Second))
		if err = other.Report(ctx, fail); err != nil {
			t.Fatal(err)
		}
	}
	v, err := site.GetTask(ctx, ref.TaskID)
	if err != nil || v.Status != api.TaskFailed || v.ActualDurationMS != nil || v.ErrorCode != "RUN_ACTIVE" || v.ActualUsage[api.HTTPRequests] != 14 {
		t.Fatal(v, err)
	}
	pool, err = (Store{DB: c.db}).Pool(ctx, "scratch-rps")
	if err != nil || pool.CooldownUntil != nil {
		t.Fatal(pool, err)
	}
	expectBalance(t, c, 0, 14, 0, 34)
}

func TestLoadEWMAAndProtection(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	c.policy.MaxPressure = 0.9
	h := ready(t, c)
	h.Sequence++
	h.Used = h.Capacity
	if err := c.Heartbeat(ctx, h); err != nil {
		t.Fatal(err)
	}
	if err := c.Heartbeat(ctx, h); !errors.Is(err, ErrStaleHeartbeat) {
		t.Fatal(err)
	}
	for _, metric := range loadMetrics {
		expectEstimate(t, c, metric, 2, 0.2)
	}
	submit(t, site, "load")
	if d, err := c.Reserve(ctx); err != nil || d != nil {
		t.Fatal(d, err)
	}
	h.Used = idleResources()
	h.Used.TxBytesPerSec = nil
	h.Sequence++
	if err := c.Heartbeat(ctx, h); err != nil {
		t.Fatal(err)
	}
	for _, metric := range loadMetrics {
		expectEstimate(t, c, metric, 2, 0.2)
	}
	if d, err := c.Reserve(ctx); err != nil || d != nil {
		t.Fatal(d, err)
	}
	h.Used = idleResources()
	h.Sequence++
	if err := c.Heartbeat(ctx, h); err != nil {
		t.Fatal(err)
	}
	reserveOne(t, c)
	var load float64
	err := c.db.QueryRowContext(ctx, `SELECT (payload->'detail'->>'load')::float8 FROM scheduler.events WHERE event_type='attempt_dispatched'`).Scan(&load)
	if err != nil || math.Abs(load-0.144) > 1e-9 {
		t.Fatal(load, err)
	}
}

func TestMissingSamplesAndInvalidReport(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	ready(t, c)
	ref := submit(t, site, "missing")
	d := reserveOne(t, c)
	for _, mutate := range []func(*api.ExecutionReport){
		func(r *api.ExecutionReport) { r.State = "unknown" },
		func(r *api.ExecutionReport) { r.State = "running"; r.ResultRef = "premature" },
		func(r *api.ExecutionReport) { r.ActualUsage[api.HTTPRequests] = -1 },
		func(r *api.ExecutionReport) { r.ErrorCode = "RATE_LIMITED" },
		func(r *api.ExecutionReport) { r.Checkpoint = json.RawMessage(" null "); r.CheckpointVersion = 3 },
	} {
		r := reportFor(d, "succeeded", 1, 1, 20)
		mutate(&r)
		if err := c.Report(ctx, r); !errors.Is(err, ErrInvalidReport) {
			t.Fatal(err)
		}
	}
	r := reportFor(d, "succeeded", 1, 1, 1)
	r.DurationMS = nil
	r.ActualUsage = nil
	if err := c.Report(ctx, r); err != nil {
		t.Fatal(err)
	}
	v, err := site.GetTask(ctx, ref.TaskID)
	if err != nil || v.Status != api.TaskSucceeded || v.ActualDurationMS != nil || len(v.ActualUsage) != 0 {
		t.Fatal(v, err)
	}
	expectBalance(t, c, 0, 7, 0, 500)
	var count int
	if err = c.db.QueryRowContext(ctx, "SELECT count(*) FROM scheduler.estimator_states WHERE scope_type='task_type'").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}
