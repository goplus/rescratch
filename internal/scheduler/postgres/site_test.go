package postgres

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

func TestQueueAdmission(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	if _, err := c.db.ExecContext(ctx, "UPDATE scheduler.scheduling_groups SET queue_capacity=1"); err != nil {
		t.Fatal(err)
	}
	const n = 10
	var wg sync.WaitGroup
	var refs [n]api.TaskRef
	var errs [n]error
	start := make(chan struct{})
	for i := range n {
		wg.Go(func() {
			<-start
			refs[i], errs[i] = s.SubmitTask(ctx, specFor(fmt.Sprint(i)))
		})
	}
	close(start)
	wg.Wait()
	var winner api.TaskRef
	for i, err := range errs {
		if err == nil {
			if winner.TaskID != "" {
				t.Fatal("overfilled group")
			}
			winner = refs[i]
			continue
		}
		var full *api.QueueFullError
		if !errors.As(err, &full) || !full.Retryable || full.Code != "QUEUE_FULL" || full.Group != "scratch-discovery" ||
			full.RetryAt.IsZero() || full.RetryAt.Location() != time.UTC || refs[i].TaskID != "" {
			t.Fatal(refs[i], err)
		}
	}
	if winner.TaskID == "" {
		t.Fatal("no winner")
	}
	v := specFor(winner.WorkKey)
	replay, err := s.SubmitTask(ctx, v)
	if err != nil || !replay.Reused || replay.TaskID != winner.TaskID {
		t.Fatal(replay, err)
	}
	v.Payload = json.RawMessage(`{"id":42}`)
	if _, err = s.SubmitTask(ctx, v); !errors.Is(err, scheduler.ErrInputConflict) {
		t.Fatal(err)
	}
	var rejected *api.PermanentRejectError
	if !errors.As(err, &rejected) || rejected.Code != "INPUT_CONFLICT" {
		t.Fatal(err)
	}
	v.Payload = json.RawMessage("bad")
	if _, err = s.SubmitTask(ctx, v); !errors.As(err, &rejected) || rejected.Code != "INVALID_TASK" {
		t.Fatal(err)
	}
	other := specFor("refresh")
	other.Group = "scratch-refresh"
	if _, err = s.SubmitTask(ctx, other); err != nil {
		t.Fatal(err)
	}
	verifyEvents(t, s, "task_submitted", "task_submitted")
	var count int
	if err = c.db.QueryRowContext(ctx, "SELECT count(*) FROM scheduler.tasks").Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
}

func TestSiteIsolationAndExpiry(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	if _, err := c.Site("", ""); err == nil {
		t.Fatal("empty scope")
	}
	other, err := c.Site("other", "other-stream")
	if err != nil {
		t.Fatal(err)
	}
	v := specFor("old")
	if _, err = other.SubmitTask(ctx, v); err == nil {
		t.Fatal("wrong submitter")
	}

	v.ExpiresAt = new(v.EligibleAt.Add(time.Hour))
	ref, err := s.SubmitTask(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = other.GetTask(ctx, ref.TaskID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	if delivery, err := c.Reserve(ctx); err != nil || delivery != nil {
		t.Fatal(delivery, err)
	}
	snap, err := s.GetTask(ctx, ref.TaskID)
	if err != nil || snap.Status != api.TaskExpired || snap.OccurredAt == nil {
		t.Fatal(snap, err)
	}
	page, err := s.WatchEvents(ctx, api.EventCursor{SubscriptionID: "updates"})
	if err != nil || len(page.Events) != 2 || !page.Events[1].OccurredAt.Equal(*snap.OccurredAt) || page.Events[1].TaskStatus != api.TaskExpired {
		t.Fatal(page, err)
	}
	if _, err = other.WatchEvents(ctx, api.EventCursor{SubscriptionID: "other-stream", Cursor: page.NextCursor}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	if _, err = other.WatchEvents(ctx, api.EventCursor{SubscriptionID: "updates"}); err == nil {
		t.Fatal("cross subscription")
	}
	if got, err := other.WatchEvents(ctx, api.EventCursor{SubscriptionID: "other-stream"}); err != nil || len(got.Events) != 0 {
		t.Fatal(got, err)
	}
	for _, change := range []func(*api.TaskSpec){
		func(v *api.TaskSpec) { v.TaskType = "unknown" },
		func(v *api.TaskSpec) { v.EstimatedDurationMS = new(int64(math.MaxInt64)) },
		func(v *api.TaskSpec) { v.Group = "unknown" },
	} {
		spec := specFor("bad")
		change(&spec)
		var refusal *api.PermanentRejectError
		if _, err = s.SubmitTask(ctx, spec); !errors.As(err, &refusal) {
			t.Fatalf("expected permanent refusal, got %v", err)
		}
	}
	verifyEvents(t, s, "task_submitted", "task_expired")
}

func TestHeartbeatRefresh(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	submit(t, site, "one")
	h := register(t, c)
	if got, err := c.Reserve(ctx); err != nil || got != nil {
		t.Fatal(got, err)
	}
	h.State = "busy"
	if err := c.Heartbeat(ctx, h); err != nil {
		t.Fatal(err)
	}
	if got, err := c.Reserve(ctx); err != nil || got != nil {
		t.Fatal(got, err)
	}
	for _, change := range []func(*api.ExecutorSnapshot){
		func(h *api.ExecutorSnapshot) { h.Sequence = 1 },
		func(h *api.ExecutorSnapshot) { h.SessionID = "old" },
		func(h *api.ExecutorSnapshot) { h.SampledAt = h.SampledAt.Add(-time.Second) },
		func(h *api.ExecutorSnapshot) { h.SampledAt = h.SampledAt.Add(time.Hour) },
		func(h *api.ExecutorSnapshot) { h.SampledAt = h.SampledAt.Add(-time.Hour) },
		func(h *api.ExecutorSnapshot) { h.State = "not-ready" },
		func(h *api.ExecutorSnapshot) { h.Used.MemoryBytes = new(int64(-1)) },
	} {
		bad := h
		bad.Sequence++
		change(&bad)
		if err := c.Heartbeat(ctx, bad); !errors.Is(err, ErrStaleHeartbeat) {
			t.Fatal(bad, err)
		}
	}
	old := h
	h = register(t, c)
	old.Sequence++
	if err := c.Heartbeat(ctx, old); !errors.Is(err, ErrStaleHeartbeat) {
		t.Fatal(err)
	}
	if err := c.Heartbeat(ctx, h); err != nil {
		t.Fatal(err)
	}
	if v, err := c.Reserve(ctx); err != nil || v == nil || v.Target.SessionID != h.SessionID {
		t.Fatal(v, err)
	}
}

func TestReservationRollback(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	ref := submit(t, s, "rollback")
	// 故意在最后一步拒绝派发事件，验证之前的预留、任务和额度一起回滚。
	if _, err := c.db.ExecContext(ctx, `ALTER TABLE scheduler.events ADD CONSTRAINT fail_dispatch CHECK(event_type<>'attempt_dispatched')`); err != nil {
		t.Fatal(err)
	}
	if v, err := c.Reserve(ctx); err == nil || v != nil {
		t.Fatal(v, err)
	}
	checkHolds(t, c.db, 0)
	var ok bool
	if err := c.db.QueryRowContext(ctx, `SELECT normal_dispatch_count=0 AND emergency_credit=1
 AND NOT EXISTS(SELECT FROM scheduler.task_attempts) FROM scheduler.scheduler_state`).Scan(&ok); err != nil || !ok {
		t.Fatal(ok, err)
	}
	snap, err := s.GetTask(ctx, ref.TaskID)
	if err != nil || snap.Status != api.TaskQueued {
		t.Fatal(snap, err)
	}
	verifyEvents(t, s, "task_submitted")
	if _, err = c.db.ExecContext(ctx, "ALTER TABLE scheduler.events DROP CONSTRAINT fail_dispatch"); err != nil {
		t.Fatal(err)
	}
	v, err := c.Reserve(ctx)
	if err != nil || v == nil || v.Dispatch.TaskID != ref.TaskID {
		t.Fatal(v, err)
	}
	checkHolds(t, c.db, 1)
}

func TestConcurrentEventCursor(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	r1 := submit(t, s, "first")
	r2 := submit(t, s, "second")
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = appendEvent(ctx, tx, event{task: r1.TaskID, kind: "first", status: api.TaskQueued}); err != nil {
		t.Fatal(err)
	}
	second, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Rollback()
	// 第二个写入者不能跳过第一个尚未提交的事件。
	var acquired bool
	if err = second.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock('scheduler.events'::regclass::bigint)`).Scan(&acquired); err != nil || acquired {
		t.Fatal(acquired, err)
	}
	page, err := s.WatchEvents(ctx, api.EventCursor{SubscriptionID: "updates"})
	if err != nil || len(page.Events) != 2 {
		t.Fatal(page, err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = appendEvent(ctx, second, event{task: r2.TaskID, kind: "second", status: api.TaskQueued}); err != nil {
		t.Fatal(err)
	}
	if err = second.Commit(); err != nil {
		t.Fatal(err)
	}
	next, err := s.WatchEvents(ctx, api.EventCursor{SubscriptionID: "updates", Cursor: page.NextCursor})
	if err != nil || len(next.Events) != 2 || next.Events[0].EventType != "first" || next.Events[1].EventType != "second" {
		t.Fatal(next, err)
	}
}

// 由固定终态样例验证两种读取接口，不模拟执行结算。
func TestTerminalResultParity(t *testing.T) {
	c, s := fixture(t)
	ref := submit(t, s, "done")
	ctx := t.Context()
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `UPDATE scheduler.tasks SET status='succeeded' WHERE id=$1`, ref.TaskID); err != nil {
		t.Fatal(err)
	}
	result := api.TaskResult{
		ActualDurationMS: new(int64(350)),
		ActualUsage:      api.ResourceVector{api.WorkerMS: 800},
		ResultRef:        "results/1",
	}
	if err = appendEvent(ctx, tx, event{
		task:   ref.TaskID,
		status: api.TaskSucceeded,
		kind:   "task_succeeded",
		result: result,
	}); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	snap, err := s.GetTask(ctx, ref.TaskID)
	if err != nil || snap.OccurredAt == nil || snap.ActualDurationMS == nil || *snap.ActualDurationMS != 350 ||
		snap.ActualUsage[api.WorkerMS] != 800 || snap.ResultRef != result.ResultRef {
		t.Fatal(snap, err)
	}
	page, err := s.WatchEvents(ctx, api.EventCursor{SubscriptionID: "updates"})
	if err != nil || len(page.Events) != 2 {
		t.Fatal(page, err)
	}
	e := page.Events[1]
	if e.TaskStatus != snap.Status || !e.OccurredAt.Equal(*snap.OccurredAt) || e.ActualDurationMS == nil ||
		*e.ActualDurationMS != *snap.ActualDurationMS || e.ActualUsage[api.WorkerMS] != 800 || e.ResultRef != snap.ResultRef {
		t.Fatal(e)
	}
}

func TestMissingTelemetryPausesDispatch(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	h := ready(t, c)
	submit(t, site, "missing-load")
	h.Sequence++
	h.Used.CPUMillis = nil
	if err := c.Heartbeat(ctx, h); err != nil {
		t.Fatal(err)
	}
	stored, err := (Store{DB: c.db}).Executor(ctx, h.ExecutorID)
	if err != nil || stored.LatestSnapshot == nil || stored.LatestSnapshot.Used.CPUMillis != nil {
		t.Fatal(stored, err)
	}
	if v, err := c.Reserve(ctx); err != nil || v != nil {
		t.Fatal("dispatched with unknown CPU", v, err)
	}
	h.Sequence++
	h.Used.CPUMillis = new(int64)
	if err := c.Heartbeat(ctx, h); err != nil {
		t.Fatal(err)
	}
	if v, err := c.Reserve(ctx); err != nil || v == nil {
		t.Fatal("explicit zero should restore scheduling", v, err)
	}
}
