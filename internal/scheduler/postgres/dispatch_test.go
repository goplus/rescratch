package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

const kind = "scratch.project.metadata.v1"

func fixture(t *testing.T) (*Core, api.Site) {
	t.Helper()
	db, cfg := seeded(t)
	profile := cfg.TaskTypes[kind]
	p := scheduler.Policy{
		Capacities: map[string]scheduler.Estimate{
			"scratch-discovery": {DurationMS: 10000},
			"scratch-refresh":   {DurationMS: 10000},
		},
		Types: map[string]scheduler.TypePolicy{kind: {
			ResourcePoolIDs: profile.ResourcePoolIDs,
			Defaults: scheduler.Estimate{
				DurationMS: *profile.DefaultDurationMS,
				Usage:      profile.DefaultUsage,
			},
		}},
		HeartbeatTTL: time.Minute,
	}
	c, err := NewCore(db, p)
	if err != nil {
		t.Fatal(err)
	}
	client, err := c.Site("site", "updates")
	if err != nil {
		t.Fatal(err)
	}
	return c, client
}

func specFor(id string) api.TaskSpec {
	return api.TaskSpec{
		Submitter:      "site",
		WorkKey:        id,
		TaskType:       kind,
		Group:          "scratch-discovery",
		Payload:        json.RawMessage(`{"id":9007199254740993}`),
		ExpectedValue:  10,
		EstimatedUsage: api.ResourceVector{api.HTTPRequests: 7},
		EligibleAt:     time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

func submit(t *testing.T, s api.Site, id string) api.TaskRef {
	t.Helper()
	ref, err := s.SubmitTask(t.Context(), specFor(id))
	if err != nil || ref.TaskID == "" || ref.Reused {
		t.Fatal(ref, err)
	}
	return ref
}

func dbNow(t testing.TB, c *Core) time.Time {
	t.Helper()
	var now time.Time
	if err := c.db.QueryRowContext(t.Context(), "SELECT clock_timestamp()").Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now.UTC()
}

func register(t *testing.T, c *Core) api.ExecutorSnapshot {
	t.Helper()
	r := api.ExecutorRegistration{
		ExecutorID:      "node",
		Endpoint:        "local",
		TaskTypes:       []string{kind},
		ResourcePoolIDs: []string{"scratch-rps", "scratch-daily", "scratch-projects"},
		MaxConcurrency:  1,
	}
	session, err := c.RegisterExecutor(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}
	return api.ExecutorSnapshot{
		ExecutorID: r.ExecutorID,
		SessionID:  session,
		Sequence:   1,
		State:      "ready",
		Capacity: api.ExecutorResources{
			CPUMillis:     new(int64(2000)),
			MemoryBytes:   new(int64(1 << 30)),
			RxBytesPerSec: new(int64(1000000)),
			TxBytesPerSec: new(int64(1000000)),
			Slots:         new(int64(4)),
		},
		Used:           idleResources(),
		SampledAt:      dbNow(t, c).Add(-time.Second),
		SampleWindowMS: 1000,
	}
}

func idleResources() api.ExecutorResources {
	return api.ExecutorResources{CPUMillis: new(int64), MemoryBytes: new(int64), RxBytesPerSec: new(int64), TxBytesPerSec: new(int64), Slots: new(int64)}
}

func ready(t *testing.T, c *Core) api.ExecutorSnapshot {
	t.Helper()
	h := register(t, c)
	if err := c.Heartbeat(t.Context(), h); err != nil {
		t.Fatal(err)
	}
	return h
}

func checkHolds(t *testing.T, db *sql.DB, count int) {
	t.Helper()
	var tasks, n, slots, requests, concurrency, rps int
	err := db.QueryRowContext(t.Context(), `SELECT
 (SELECT count(*) FROM scheduler.tasks WHERE status='leased'),
 (SELECT count(*) FROM scheduler.task_attempts WHERE settled_at IS NULL),
 (SELECT sum(fairness_reserved_usage) FROM scheduler.scheduling_groups),
 (SELECT reserved FROM scheduler.resource_pools WHERE id='scratch-daily'),
 (SELECT reserved FROM scheduler.resource_pools WHERE id='scratch-projects'),
 (SELECT reserved FROM scheduler.resource_pools WHERE id='scratch-rps')`).Scan(&tasks, &n, &slots, &requests, &concurrency, &rps)
	if err != nil || tasks != count || n != count || slots != 500*count || requests != 7*count || concurrency != count || rps != 0 {
		t.Fatalf("wanted %d held, tasks=%d attempts=%d slot_ms=%d requests=%d shared=%d rps=%d err=%v", count, tasks, n, slots, requests, concurrency, rps, err)
	}
}

type adapter struct {
	send    func(context.Context, api.Target, api.Dispatch) (api.Disposition, error)
	inspect func(context.Context, api.Target, string) (api.Disposition, error)
}

func (a adapter) Dispatch(ctx context.Context, target api.Target, d api.Dispatch) (api.Disposition, error) {
	return a.send(ctx, target, d)
}
func (a adapter) Inspect(ctx context.Context, target api.Target, id string) (api.Disposition, error) {
	return a.inspect(ctx, target, id)
}

func TestLostResponseAndReconciliation(t *testing.T) {
	c, client := fixture(t)
	h := ready(t, c)
	ref := submit(t, client, "one")
	ctx := t.Context()
	calls := 0
	transport := adapter{send: func(ctx context.Context, target api.Target, d api.Dispatch) (api.Disposition, error) {
		calls++
		// 外部请求发出前，另一连接必须已经能查到尝试、租约及所有预留。
		checkHolds(t, c.db, 1)
		stored, err := c.Lookup(ctx, d.DispatchID)
		if err != nil || !reflect.DeepEqual(stored.Dispatch, d) || stored.Target != target || d.TaskID != ref.TaskID ||
			d.AttemptID == "" || d.LeaseID == "" || d.ReservedUsage[api.HTTPRequests] != 7 || d.EffectiveUsage[api.WorkerMS] != 240 {
			t.Fatal(stored, d, err)
		}
		return api.Rejected, context.DeadlineExceeded
	}}
	dispatcher := scheduler.Dispatcher{Outbox: c, Adapter: transport}
	v, err := dispatcher.DispatchNext(ctx)
	if !errors.Is(err, context.DeadlineExceeded) || v.State != api.Unknown {
		t.Fatal(v, err)
	}
	checkHolds(t, c.db, 1)
	var status string
	if err = c.db.QueryRowContext(ctx, `SELECT status FROM scheduler.task_attempts`).Scan(&status); err != nil || status != "unknown" {
		t.Fatal(status, err)
	}
	submit(t, client, "two")
	if next, err := dispatcher.DispatchNext(ctx); err != nil || next != nil || calls != 1 {
		t.Fatal(next, err)
	}
	newer, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	ready(t, newer)
	inspected := 0
	transport.inspect = func(_ context.Context, target api.Target, id string) (api.Disposition, error) {
		inspected++
		if target.SessionID != h.SessionID || id != v.Dispatch.DispatchID {
			t.Fatal(target, id)
		}
		if inspected == 1 {
			return api.Unknown, nil
		}
		return api.Accepted, nil
	}
	dispatcher = scheduler.Dispatcher{Outbox: newer, Adapter: transport}
	for _, want := range []api.Disposition{api.Unknown, api.Accepted, api.Accepted} {
		got, err := dispatcher.Reconcile(ctx, v.Dispatch.DispatchID)
		if err != nil || got.State != want {
			t.Fatal(got, err)
		}
	}
	if inspected != 2 || calls != 1 {
		t.Fatal(inspected, calls)
	}
	if state, err := newer.Record(ctx, v.Dispatch.DispatchID, api.Rejected); err != nil || state != api.Accepted {
		t.Fatal(state, err)
	}
	checkHolds(t, c.db, 1)
	verifyEvents(t, client, "task_submitted", "attempt_dispatched", "dispatch_unknown", "task_submitted", "dispatch_accepted")
}

func TestRejectionReleasesOnlyOnce(t *testing.T) {
	c, client := fixture(t)
	ready(t, c)
	ref := submit(t, client, "retry")
	ctx := t.Context()
	dispatcher := scheduler.Dispatcher{
		Outbox:  c,
		Adapter: adapter{send: func(context.Context, api.Target, api.Dispatch) (api.Disposition, error) { return api.Rejected, nil }},
	}
	v, err := dispatcher.DispatchNext(ctx)
	if err != nil || v == nil || v.State != api.Rejected {
		t.Fatal(v, err)
	}
	checkHolds(t, c.db, 0)
	task, err := client.GetTask(ctx, ref.TaskID)
	if err != nil || task.Status != api.TaskQueued || task.OccurredAt != nil {
		t.Fatal(task, err)
	}
	next, err := c.Reserve(ctx)
	if err != nil || next == nil || next.Dispatch.DispatchID == v.Dispatch.DispatchID || next.Dispatch.TaskID != ref.TaskID {
		t.Fatal(next, err)
	}
	if status, err := c.Record(ctx, v.Dispatch.DispatchID, api.Rejected); err != nil || status != api.Rejected {
		t.Fatal(status, err)
	}
	checkHolds(t, c.db, 1)
	verifyEvents(t, client, "task_submitted", "attempt_dispatched", "dispatch_rejected", "attempt_dispatched")
}

func TestCompetingCores(t *testing.T) {
	for _, jobs := range []int{1, 2} {
		t.Run(fmt.Sprintf("tasks=%d", jobs), func(t *testing.T) {
			c, client := fixture(t)
			ready(t, c)
			for i := range jobs {
				submit(t, client, fmt.Sprint(i))
			}
			const clients = 6
			results := make([]*scheduler.Delivery, clients)
			errs := make([]error, clients)
			var wg sync.WaitGroup
			start := make(chan struct{})
			for i := range clients {
				core, err := NewCore(c.db, c.policy)
				if err != nil {
					t.Fatal(err)
				}
				wg.Go(func() {
					<-start
					results[i], errs[i] = core.Reserve(t.Context())
				})
			}
			close(start)
			wg.Wait()
			count := 0
			for i, v := range results {
				if errs[i] != nil {
					t.Fatal(i, errs[i])
				}
				if v != nil {
					count++
				}
			}
			if count != 1 {
				t.Fatal(count)
			}
			checkHolds(t, c.db, 1)
		})
	}
}

func verifyEvents(t *testing.T, s api.Site, want ...string) {
	t.Helper()
	var kinds []string
	c := api.EventCursor{SubscriptionID: "updates", Limit: 2}
	for range len(want) + 1 {
		page, err := s.WatchEvents(t.Context(), c)
		if err != nil {
			t.Fatal(err)
		}
		again, err := s.WatchEvents(t.Context(), c)
		if err != nil || !reflect.DeepEqual(again, page) {
			t.Fatal(again, page, err)
		}
		if len(page.Events) == 0 {
			if c.Cursor != page.NextCursor {
				t.Fatal(c, page)
			}
			break
		}
		for _, e := range page.Events {
			if e.TaskID == "" || e.EventID == "" || e.TaskStatus == "" || e.OccurredAt.IsZero() {
				t.Fatal(e)
			}
			kinds = append(kinds, e.EventType)
		}
		c.Cursor = page.NextCursor
	}
	if !slices.Equal(kinds, want) {
		t.Fatal(kinds, want)
	}
}

func TestCreditAndWindowReservation(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	h := ready(t, c)
	submit(t, site, "regular")
	urgent := specFor("urgent")
	urgent.Group = "scratch-refresh"
	urgent.DueAt = new(dbNow(t, c).Add(30 * time.Second))
	ref, err := site.SubmitTask(ctx, urgent)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.db.ExecContext(ctx, `UPDATE scheduler.scheduler_state SET urgent_slack_ms=60000;
  UPDATE scheduler.scheduling_groups SET fairness_settled_usage=5000 WHERE id='scratch-refresh';
  UPDATE scheduler.resource_pools SET capacity=7 WHERE id='scratch-daily'`); err != nil {
		t.Fatal(err)
	}
	v, err := c.Reserve(ctx)
	if err != nil || v == nil || v.Dispatch.TaskID != ref.TaskID {
		t.Fatal(v, err)
	}
	var ok bool
	err = c.db.QueryRowContext(ctx, `SELECT normal_dispatch_count=0 AND emergency_credit=0
 AND (SELECT fairness_reserved_usage=500 FROM scheduler.scheduling_groups WHERE id='scratch-refresh')
 FROM scheduler.scheduler_state`).Scan(&ok)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, err = c.db.ExecContext(ctx, `UPDATE scheduler.executors SET max_concurrency=2`); err != nil {
		t.Fatal(err)
	}
	h.Sequence++
	if err = c.Heartbeat(ctx, h); err != nil {
		t.Fatal(err)
	}
	if next, err := c.Reserve(ctx); err != nil || next != nil {
		t.Fatal(next, err)
	}
	if _, err = c.Record(ctx, v.Dispatch.DispatchID, api.Rejected); err != nil {
		t.Fatal(err)
	}
	if _, err = c.db.ExecContext(ctx, `UPDATE scheduler.resource_pools SET consumed=capacity,window_started_at=now()-interval '2 days',
  window_ends_at=now()-interval '1 day' WHERE id='scratch-daily'`); err != nil {
		t.Fatal(err)
	}
	next, err := c.Reserve(ctx)
	if err != nil || next == nil || next.Dispatch.TaskID == ref.TaskID {
		t.Fatal(next, err)
	}
	checkHolds(t, c.db, 1)
}

func TestRejectedReleaseIsAtomic(t *testing.T) {
	c, client := fixture(t)
	ctx := t.Context()
	ready(t, c)
	submit(t, client, "mismatch")
	d, err := c.Reserve(ctx)
	if err != nil || d == nil {
		t.Fatal(err)
	}
	if _, err = c.db.ExecContext(ctx, `UPDATE scheduler.resource_pools SET reserved=0 WHERE id='scratch-projects'`); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Record(ctx, d.Dispatch.DispatchID, api.Rejected); err == nil {
		t.Fatal("released a mismatched reservation")
	}
	if _, err = c.db.ExecContext(ctx, `UPDATE scheduler.resource_pools SET reserved=1 WHERE id='scratch-projects'`); err != nil {
		t.Fatal(err)
	}
	checkHolds(t, c.db, 1)
	if _, err = c.Record(ctx, d.Dispatch.DispatchID, ""); err == nil {
		t.Fatal("accepted invalid result")
	}
	if _, err = c.Record(ctx, d.Dispatch.DispatchID, api.Rejected); err != nil {
		t.Fatal(err)
	}
	checkHolds(t, c.db, 0)
	verifyEvents(t, client, "task_submitted", "attempt_dispatched", "dispatch_rejected")
}

func TestInvalidRegistrationAndPolicy(t *testing.T) {
	c, _ := fixture(t)
	for _, kindName := range []string{kind, "unknown"} {
		_, err := c.RegisterExecutor(t.Context(), api.ExecutorRegistration{
			ExecutorID: "broken",
			Endpoint:   "local",
			TaskTypes:  []string{kindName},
		})
		if err == nil {
			t.Fatal("accepted invalid registration")
		}
	}
	if _, err := c.RegisterExecutor(t.Context(), api.ExecutorRegistration{}); err == nil {
		t.Fatal("accepted empty node")
	}
	if _, err := NewCore(nil, c.policy); err == nil {
		t.Fatal("accepted nil db")
	}
	if _, err := NewCore(c.db, scheduler.Policy{}); err == nil {
		t.Fatal("accepted empty policy")
	}
	c.policy.Types[kind] = scheduler.TypePolicy{ResourcePoolIDs: []string{"x", "x"}}
	if _, err := NewCore(c.db, c.policy); err == nil {
		t.Fatal("accepted duplicate pool binding")
	}
}
