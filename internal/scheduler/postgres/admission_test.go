package postgres

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	client "github.com/goplus/rescratch/api/scheduler/client"
	"github.com/goplus/rescratch/internal/scheduler"
	sitehttp "github.com/goplus/rescratch/internal/scheduler/http"
)

func TestObsoleteTaskDoesNotBlockOrLoseExpiry(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	old := specFor("obsolete")
	old.ExpiresAt = new(old.EligibleAt.Add(time.Hour))
	ref, err := s.SubmitTask(ctx, old)
	if err != nil {
		t.Fatal(err)
	}
	stale := submit(t, s, "stale")
	if _, err := c.db.ExecContext(ctx, `UPDATE scheduler.tasks SET task_type='obsolete.v1'`); err != nil {
		t.Fatal(err)
	}
	normal := submit(t, s, "valid")
	v, err := c.Reserve(ctx)
	if err != nil || v == nil || v.Dispatch.TaskID != normal.TaskID {
		t.Fatal(v, err)
	}
	for id, want := range map[string]api.TaskStatus{ref.TaskID: api.TaskExpired, stale.TaskID: api.TaskQueued} {
		if got, err := s.GetTask(ctx, id); err != nil || got.Status != want {
			t.Fatal(id, got, err)
		}
	}
	if v, err = c.Reserve(ctx); err != nil || v != nil {
		t.Fatal(v, err)
	}
}

func TestQueueHoldsReturnCapacity(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	if _, err := c.db.ExecContext(ctx, "UPDATE scheduler.scheduling_groups SET queue_capacity=1"); err != nil {
		t.Fatal(err)
	}
	a := submit(t, s, "first")
	v, err := c.Reserve(ctx)
	if err != nil || v == nil {
		t.Fatal(err)
	}
	for _, status := range []api.Disposition{api.Unknown, api.Rejected} {
		if _, err = c.Record(ctx, v.Dispatch.DispatchID, status); err != nil {
			t.Fatal(err)
		}
		var full *api.QueueFullError
		if _, err = s.SubmitTask(ctx, specFor("second")); !errors.As(err, &full) {
			t.Fatal(err)
		}
		if ref, err := s.SubmitTask(ctx, specFor("first")); err != nil || !ref.Reused || ref.TaskID != a.TaskID {
			t.Fatal(ref, err)
		}
	}
	checkHolds(t, c.db, 0)
}

func TestInvalidSiteAndDispatchIDs(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	_, get := s.GetTask(ctx, "bad")
	_, watch := s.WatchEvents(ctx, api.EventCursor{SubscriptionID: "updates", Cursor: "bad"})
	_, lookup := c.Lookup(ctx, "bad")
	_, record := c.Record(ctx, "bad", api.Accepted)
	for _, err := range []error{get, watch, lookup, record} {
		if !errors.Is(err, ErrInvalidID) {
			t.Fatal(err)
		}
	}
}

func TestAdmissionAndReceiptLockScope(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	submit(t, s, "first")
	v, err := c.Reserve(ctx)
	if err != nil || v == nil {
		t.Fatal(v, err)
	}
	q := c.queue
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT scope_id FROM scheduler.scheduler_state FOR NO KEY UPDATE;
 SELECT id FROM scheduler.scheduling_groups WHERE id='scratch-refresh' FOR NO KEY UPDATE`); err != nil {
		t.Fatal(err)
	}
	fast, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	spec := specFor("unlimited")
	spec.Group = "scratch-refresh"
	if _, err = s.SubmitTask(fast, spec); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Record(fast, v.Dispatch.DispatchID, api.Accepted); err != nil {
		t.Fatal(err)
	}
	blocked, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if _, err = c.Reserve(blocked); err == nil || c.queue != q {
		t.Fatal("lost queue while waiting for lock", err)
	}
}

// 用延迟到 COMMIT 的约束模拟提交报错。此时不能发送，也不能丢掉对账身份。
func TestCommitErrorKeepsDispatchID(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	ref := submit(t, s, "uncertain")
	_, err := c.db.ExecContext(ctx, `CREATE FUNCTION scheduler.fail_commit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'reservation commit failed'; END $$;
 CREATE CONSTRAINT TRIGGER fail_commit AFTER INSERT ON scheduler.task_attempts
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION scheduler.fail_commit()`)
	if err != nil {
		t.Fatal(err)
	}
	d := scheduler.Dispatcher{Outbox: c, Adapter: adapter{send: func(context.Context, api.Target, api.Dispatch) (api.Disposition, error) {
		t.Fatal("sent unconfirmed reservation")
		return api.Unknown, nil
	}}}
	v, err := d.DispatchNext(ctx)
	if err == nil || v == nil || v.Dispatch.DispatchID == "" || v.Dispatch.TaskID != ref.TaskID || v.State != api.Unknown {
		t.Fatal(v, err)
	}
	checkHolds(t, c.db, 0)
}

func TestMissingPoolUsageAndScoring(t *testing.T) {
	c, s := fixture(t)
	// 该场景要求提交单和调度默认值都缺少上传量。
	delete(c.policy.Types[kind].Defaults.Usage, api.UploadBytes)
	ctx := t.Context()
	ready(t, c)
	if _, err := c.db.ExecContext(ctx, `UPDATE scheduler.resource_pools SET resource='upload_bytes' WHERE mode='window'`); err != nil {
		t.Fatal(err)
	}
	submit(t, s, "missing")
	if v, err := c.Reserve(ctx); err != nil || v != nil {
		t.Fatal(v, err)
	}
	spec := specFor("ok")
	spec.EstimatedUsage[api.UploadBytes] = 1
	want, err := s.SubmitTask(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := c.Reserve(ctx); err != nil || v == nil || v.Dispatch.TaskID != want.TaskID {
		t.Fatal(v, err)
	}
	c.policy.Capacities[spec.Group] = scheduler.Estimate{Usage: api.ResourceVector{api.UploadBytes: 10}}
	spec.WorkKey = "zero"
	spec.EstimatedUsage[api.UploadBytes] = 0
	if _, err = s.SubmitTask(ctx, spec); err == nil {
		t.Fatal("accepted zero cost")
	}
}

func TestPendingBandwidthRestored(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	c.policy.BandwidthMode = "enforce"
	h := ready(t, c)
	if _, err := c.db.ExecContext(ctx, "UPDATE scheduler.executors SET max_concurrency=4"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"one", "two"} {
		spec := specFor(id)
		spec.EstimatedUsage[api.DownloadBytes] = 300000
		if _, err := s.SubmitTask(ctx, spec); err != nil {
			t.Fatal(err)
		}
	}
	d, err := c.Reserve(ctx)
	if err != nil || d == nil {
		t.Fatal(d, err)
	}
	if _, err = c.Record(ctx, d.Dispatch.DispatchID, api.Unknown); err != nil {
		t.Fatal(err)
	}
	newer, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	h.Sequence++
	h.SampledAt = dbNow(t, c)
	if err = newer.Heartbeat(ctx, h); err != nil {
		t.Fatal(err)
	}
	if v, err := newer.Reserve(ctx); err != nil || v != nil {
		t.Fatal(v, err)
	}
	if err = newer.Report(ctx, reportFor(d, api.AttemptRunning, 1, 1, 100)); err != nil {
		t.Fatal(err)
	}
	if v, err := newer.Reserve(ctx); err != nil || v != nil {
		t.Fatal("uncovered", v, err)
	}
	h.Sequence++
	h.Running = 1
	h.Used.Slots = new(int64(1))
	h.Used.RxBytesPerSec = new(int64(300000))
	h.SampleWindowMS = 1
	time.Sleep(2 * time.Millisecond)
	h.SampledAt = dbNow(t, c)
	if err = newer.Heartbeat(ctx, h); err != nil {
		t.Fatal(err)
	}
	if err = newer.Heartbeat(ctx, h); !errors.Is(err, ErrStaleHeartbeat) {
		t.Fatal(err)
	}
	if v, err := newer.Reserve(ctx); err != nil || v == nil {
		t.Fatal(v, err)
	}
}

func TestRefillHTTPAndDailyWindow(t *testing.T) {
	db, cfg := seeded(t)
	ctx := t.Context()
	if err := ApplySiteConfig(ctx, db, cfg); err != nil {
		t.Fatal(err)
	}
	p, err := PublishedPolicy(ctx, db, time.Minute, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	c, err := NewCore(db, p)
	if err != nil {
		t.Fatal(err)
	}
	ready(t, c)
	site, err := OpenSite(ctx, c.db, "site", "updates")
	if err != nil {
		t.Fatal(err)
	}
	wake := make(chan struct{}, 1)
	const token = "test-group-token-123"
	h, err := sitehttp.NewNotifyingHandler(site, token, wake)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	cl, err := client.NewClient(server.URL, token, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	status := func() api.GroupStatus {
		v, err := cl.GetGroupStatus(ctx, "scratch-discovery", time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	future := specFor("future")
	future.EligibleAt = time.Now().Add(time.Hour)
	if _, err = cl.SubmitTask(ctx, future); err != nil {
		t.Fatal(err)
	}
	submit(t, cl, "one")
	if len(wake) != 1 {
		t.Fatal("missing wakeup")
	}
	if v := status(); v.Selectable != 1 || v.Remaining == nil || *v.Remaining != 998 {
		t.Fatal(v)
	}
	d := reserveOne(t, c)
	if v := status(); v.Selectable != 0 || v.Dispatched != 1 || *v.Remaining != 998 {
		t.Fatal(v)
	}
	if err = c.AcceptFinal(ctx, d.Target.ExecutorID, d.Target.Endpoint, reportFor(d, api.AttemptSucceeded, 1, 1000001, 500)); err != nil {
		t.Fatal(err)
	}
	submit(t, cl, "next")
	if v := status(); v.Selectable != 1 || v.Paused != "" {
		t.Fatal(v)
	}
	reserveOne(t, c)
	if _, err = c.db.ExecContext(ctx, "UPDATE scheduler.resource_pools SET cooldown_until=now()+interval '10 seconds'"); err != nil {
		t.Fatal(err)
	}
	if v := status(); v.Selectable != 0 || v.Paused != "pool" || v.RetryAt == nil {
		t.Fatal(v)
	}
}

func TestBandwidthRollbackPreservesInFlightAndQueue(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	c.policy.BandwidthMode = "enforce"
	ready(t, c)
	submit(t, s, "running")
	d := reserveOne(t, c)
	if err := c.Report(ctx, reportFor(d, api.AttemptRunning, 1, 3, 100)); err != nil {
		t.Fatal(err)
	}
	next := submit(t, s, "waiting")
	policy := c.policy
	policy.BandwidthMode = "off"
	old, err := NewCore(c.db, policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = old.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	ready(t, old)
	expectBalance(t, old, 4, 3, 1, 0)
	if got, err := old.Reserve(ctx); err != nil || got != nil {
		t.Fatal(got, err)
	}
	final := reportFor(d, api.AttemptSucceeded, 2, 7, 500)
	for range 2 {
		if err = old.AcceptFinal(ctx, d.Target.ExecutorID, d.Target.Endpoint, final); err != nil {
			t.Fatal(err)
		}
	}
	expectBalance(t, old, 0, 7, 0, 500)
	if got := reserveOne(t, old); got.Dispatch.TaskID != next.TaskID {
		t.Fatal(got)
	}
}
