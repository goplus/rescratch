package postgres

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

func TestDispatchRequiresDependenciesAndKnownID(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	ready(t, c)
	submit(t, site, "pending")
	const unknownID = "00000000-0000-0000-0000-000000000001"
	for _, d := range []scheduler.Dispatcher{{Outbox: c}, {Adapter: adapter{}}} {
		if v, err := d.DispatchReserved(ctx, &scheduler.Delivery{}); err == nil || v != nil {
			t.Fatal(v, err)
		}
		if v, err := d.DispatchNext(ctx); err == nil || v != nil {
			t.Fatal(v, err)
		}
		if v, err := d.Reconcile(ctx, unknownID); err == nil || v != nil {
			t.Fatal(v, err)
		}
	}
	d := scheduler.Dispatcher{Outbox: c, Adapter: adapter{}}
	if v, err := d.Reconcile(ctx, unknownID); !errors.Is(err, sql.ErrNoRows) || v != nil {
		t.Fatal(v, err)
	}
	if state, err := c.Record(ctx, unknownID, api.Rejected); !errors.Is(err, sql.ErrNoRows) || state != api.Unknown {
		t.Fatal(state, err)
	}
	checkHolds(t, c.db, 0)
	verifyEvents(t, site, "task_submitted")
}

// 在独立测试库的不同写入点触发约束错误，核对同一事务内更早的写入也已撤销。
func TestReservationWriteFailures(t *testing.T) {
	for _, tc := range []struct {
		table string // 写入失败的位置
		check string // 拒绝本轮写入的约束
	}{
		{"resource_pools", "id <> 'scratch-projects' OR reserved=0"},
		{"task_attempts", "status <> 'created'"},
		{"tasks", "status <> 'leased'"},
		{"scheduling_groups", "fairness_reserved_usage=0"},
		{"scheduler_state", "normal_dispatch_count=0"},
	} {
		t.Run(tc.table, func(t *testing.T) {
			c, site := fixture(t)
			ctx := t.Context()
			ready(t, c)
			ref := submit(t, site, "retry")
			alter := "ALTER TABLE scheduler." + tc.table
			if _, err := c.db.ExecContext(ctx, alter+" ADD CONSTRAINT fail_reservation CHECK ("+tc.check+")"); err != nil {
				t.Fatal(err)
			}
			v, err := c.Reserve(ctx)
			var pgErr *pq.Error
			if v != nil || !errors.As(err, &pgErr) || pgErr.Constraint != "fail_reservation" {
				t.Fatal(v, err)
			}
			checkHolds(t, c.db, 0)
			verifyEvents(t, site, "task_submitted")
			if _, err = c.db.ExecContext(ctx, alter+" DROP CONSTRAINT fail_reservation"); err != nil {
				t.Fatal(err)
			}
			v, err = c.Reserve(ctx)
			if err != nil || v == nil || v.Dispatch.TaskID != ref.TaskID {
				t.Fatal(v, err)
			}
			checkHolds(t, c.db, 1)
			var first bool
			if err = c.db.QueryRowContext(ctx, `SELECT attempt_no=1 FROM scheduler.task_attempts WHERE id=$1`, v.Dispatch.AttemptID).Scan(&first); err != nil || !first {
				t.Fatal(first, err)
			}
		})
	}
}

// 远端调用超时且本地写回也失败时，保留两种错误和原派发身份供对账。
func TestLostResponseWithFailedReceipt(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	ready(t, c)
	submit(t, site, "uncertain")
	if _, err := c.db.ExecContext(ctx, `ALTER TABLE scheduler.events ADD CONSTRAINT fail_receipt
        CHECK(event_type NOT IN ('dispatch_unknown','dispatch_accepted'))`); err != nil {
		t.Fatal(err)
	}
	calls := 0
	var target api.Target
	var id string
	d := scheduler.Dispatcher{Outbox: c, Adapter: adapter{
		send: func(_ context.Context, node api.Target, dispatch api.Dispatch) (api.Disposition, error) {
			calls++
			target, id = node, dispatch.DispatchID
			return api.Unknown, context.DeadlineExceeded
		},
		inspect: func(_ context.Context, node api.Target, dispatchID string) (api.Disposition, error) {
			if node != target || dispatchID != id {
				t.Fatal(node, dispatchID)
			}
			return api.Accepted, nil
		},
	}}
	v, err := d.DispatchNext(ctx)
	var pgErr *pq.Error
	if v == nil || v.Dispatch.DispatchID != id || !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &pgErr) || pgErr.Constraint != "fail_receipt" {
		t.Fatal(v, err)
	}
	if _, err = d.Reconcile(ctx, id); !errors.As(err, &pgErr) || pgErr.Constraint != "fail_receipt" {
		t.Fatal(err)
	}
	checkHolds(t, c.db, 1)
	verifyEvents(t, site, "task_submitted", "attempt_dispatched")
	var pending bool
	if err = c.db.QueryRowContext(ctx, `SELECT a.status='created' AND e.published_at IS NULL
        FROM scheduler.task_attempts a JOIN scheduler.events e ON e.attempt_id=a.id
        WHERE a.dispatch_id=$1 AND e.event_type='attempt_dispatched'`, id).Scan(&pending); err != nil || !pending {
		t.Fatal(pending, err)
	}
	if _, err = c.db.ExecContext(ctx, "ALTER TABLE scheduler.events DROP CONSTRAINT fail_receipt"); err != nil {
		t.Fatal(err)
	}
	v, err = d.Reconcile(ctx, id)
	if err != nil || v == nil || v.State != api.Accepted || calls != 1 {
		t.Fatal(v, calls, err)
	}
	checkHolds(t, c.db, 1)
	verifyEvents(t, site, "task_submitted", "attempt_dispatched", "dispatch_accepted")
}

func TestCancelledCallsLeaveQueueIntact(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	h := ready(t, c)
	ref := submit(t, site, "pending")
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := site.SubmitTask(stopped, specFor("cancelled")); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := site.WatchEvents(stopped, api.EventCursor{SubscriptionID: "updates"}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if v, err := c.Reserve(stopped); v != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(v, err)
	}
	verifyEvents(t, site, "task_submitted")
	v, err := c.Reserve(ctx)
	if err != nil || v == nil || v.Dispatch.TaskID != ref.TaskID || v.Target.SessionID != h.SessionID {
		t.Fatal(v, err)
	}
	if state, err := c.Record(stopped, v.Dispatch.DispatchID, api.Rejected); state != api.Unknown || !errors.Is(err, context.Canceled) {
		t.Fatal(state, err)
	}
	checkHolds(t, c.db, 1)
	verifyEvents(t, site, "task_submitted", "attempt_dispatched")
}

// 注册和受理的事件写入失败后，旧会话仍可派发，同一工作键仍可首次提交。
func TestAdmissionEventFailurePreservesSession(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	h := ready(t, c)
	if _, err := c.db.ExecContext(ctx, `ALTER TABLE scheduler.events ADD CONSTRAINT fail_admission
        CHECK (event_type NOT IN ('executor_registered','task_submitted')) NOT VALID`); err != nil {
		t.Fatal(err)
	}
	registration := api.ExecutorRegistration{
		ExecutorID: h.ExecutorID, Endpoint: "replacement",
		TaskTypes: []string{kind}, ResourcePoolIDs: c.policy.Types[kind].ResourcePoolIDs, MaxConcurrency: 1,
	}
	var pgErr *pq.Error
	if session, err := c.RegisterExecutor(ctx, registration); session != "" || !errors.As(err, &pgErr) || pgErr.Constraint != "fail_admission" {
		t.Fatal(session, err)
	}
	if ref, err := site.SubmitTask(ctx, specFor("retry-admission")); ref.TaskID != "" || !errors.As(err, &pgErr) || pgErr.Constraint != "fail_admission" {
		t.Fatal(ref, err)
	}
	verifyEvents(t, site)
	if _, err := c.db.ExecContext(ctx, "ALTER TABLE scheduler.events DROP CONSTRAINT fail_admission"); err != nil {
		t.Fatal(err)
	}
	h.Sequence++
	if err := c.Heartbeat(ctx, h); err != nil {
		t.Fatal(err)
	}
	ref := submit(t, site, "retry-admission")
	v, err := c.Reserve(ctx)
	if err != nil || v == nil || v.Target.SessionID != h.SessionID || v.Dispatch.TaskID != ref.TaskID {
		t.Fatal(v, err)
	}
	verifyEvents(t, site, "task_submitted", "attempt_dispatched")
}
