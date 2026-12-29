package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

type recoveryAdapter struct {
	adapter
	final *api.ExecutionReport // 可信执行记录中已落盘的回执
}

func (a *recoveryAdapter) FinalReport(context.Context, api.Target, string) (*api.ExecutionReport, error) {
	return a.final, nil
}

func TestRecoverLostResponseAndFence(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	old := ready(t, c)
	ref := submit(t, site, "lost")
	d := reserveOne(t, c)
	submit(t, site, "pending")
	if _, err := c.db.ExecContext(ctx, `UPDATE scheduler.scheduler_state SET normal_dispatch_count=11,emergency_credit=4;
        UPDATE scheduler.scheduling_groups SET fairness_reserved_usage=0;
        UPDATE scheduler.resource_pools SET reserved=0`); err != nil {
		t.Fatal(err)
	}
	next, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	a := &recoveryAdapter{}
	visits := 0
	a.inspect = func(_ context.Context, target api.Target, id string) (api.Disposition, error) {
		visits++
		if target != d.Target || id != d.Dispatch.DispatchID {
			t.Fatal(target, id)
		}
		if visits == 1 {
			return api.Unknown, context.DeadlineExceeded
		}
		return api.Accepted, nil
	}
	if err = next.Recover(ctx, a); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	checkHolds(t, c.db, 1)
	if _, err = c.Reserve(ctx); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if _, err = c.Record(ctx, d.Dispatch.DispatchID, api.Rejected); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	old.Sequence++
	if err = next.Heartbeat(ctx, old); !errors.Is(err, ErrStaleHeartbeat) {
		t.Fatal(err)
	}
	ready(t, next)
	if err = next.ReconcilePending(ctx, a); err != nil {
		t.Fatal(err)
	}
	if v, err := next.Reserve(ctx); err != nil || v != nil {
		t.Fatal(v, err)
	}
	r := reportFor(d, "succeeded", 1, 6, 30)
	if err = next.Report(ctx, r); !errors.Is(err, ErrStaleReport) {
		t.Fatal(err)
	}
	if err = c.Report(ctx, r); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	a.final = &r
	if err = next.ReconcilePending(ctx, a); err != nil {
		t.Fatal(err)
	}
	if err = next.ReconcilePending(ctx, a); err != nil || visits != 3 {
		t.Fatal(visits, err)
	}
	task, err := site.GetTask(ctx, ref.TaskID)
	if err != nil || task.Status != api.TaskSucceeded {
		t.Fatal(task, err)
	}
	expectBalance(t, next, 0, 6, 0, 30)
	var ok bool
	if err = next.db.QueryRowContext(ctx, `SELECT normal_dispatch_count=11 AND emergency_credit=4
        FROM scheduler.scheduler_state`).Scan(&ok); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if v := reserveOne(t, next); v.Dispatch.TaskID == ref.TaskID {
		t.Fatal(v)
	}
}

func TestRecoverProgressAndCheckpoint(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	submit(t, s, "progress")
	d := reserveOne(t, c)
	r := reportFor(d, "running", 1, 2, 10)
	r.Checkpoint = json.RawMessage(`"page-3"`)
	r.CheckpointVersion = 1
	if err := c.Report(ctx, r); err != nil {
		t.Fatal(err)
	}
	next, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	a := &recoveryAdapter{}
	a.inspect = func(context.Context, api.Target, string) (api.Disposition, error) { return api.Accepted, nil }
	if err = next.Recover(ctx, a); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, next, 5, 2, 1, 0)
	ready(t, next)
	if v, err := next.Reserve(ctx); err != nil || v != nil {
		t.Fatal(v, err)
	}
	fail := reportFor(d, "failed", 2, 4, 20)
	fail.ErrorCode = "STOPPED"
	fail.RetryAt = new(dbNow(t, next).Add(-time.Second))
	a.final = &fail
	if err = next.ReconcilePending(ctx, a); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, next, 0, 4, 0, 20)
	v := reserveOne(t, next)
	if string(v.Dispatch.Checkpoint) != `"page-3"` || v.Dispatch.CheckpointVersion != 1 || v.Dispatch.LeaseID == d.Dispatch.LeaseID {
		t.Fatal(v)
	}
	// 已确认受理的过期租约也需查询，拒绝推翻已有的受理结果。
	if _, err = next.Record(ctx, v.Dispatch.DispatchID, api.Accepted); err != nil {
		t.Fatal(err)
	}
	if _, err = next.db.ExecContext(ctx, `UPDATE scheduler.task_attempts SET lease_expires_at=now() WHERE settled_at IS NULL`); err != nil {
		t.Fatal(err)
	}
	if err = next.Report(ctx, reportFor(v, "succeeded", 1, 1, 1)); !errors.Is(err, ErrStaleReport) {
		t.Fatal(err)
	}
	a.inspect = func(context.Context, api.Target, string) (api.Disposition, error) { return api.Rejected, nil }
	if err = next.ReconcilePending(ctx, a); err == nil {
		t.Fatal("released accepted work")
	}
	expectBalance(t, next, 7, 4, 1, 20)
}

func TestForecastRefreshAndRestart(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	for _, id := range []string{"a", "b", "c"} {
		spec := specFor(id)
		spec.EstimatedDurationMS = new(int64(500))
		if _, err := s.SubmitTask(ctx, spec); err != nil {
			t.Fatal(err)
		}
	}
	first := reserveOne(t, c)
	if err := c.Report(ctx, reportFor(first, "succeeded", 1, 70, 5000)); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, c, 0, 70, 0, 5000)
	expectEstimate(t, c, durationMetric, 1, 1.6)
	// 另外两项在首个完成样本出现之前已经入堆。
	second := reserveOne(t, c)
	if second.Dispatch.ReservedUsage[api.HTTPRequests] != 11 {
		t.Fatal(second)
	}
	if err := c.Report(ctx, reportFor(second, "succeeded", 1, 7, 500)); err != nil {
		t.Fatal(err)
	}
	expectEstimate(t, c, durationMetric, 2, 1.48)
	next, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Recover(ctx, noPending(t)); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, next, 0, 77, 0, 5500)
	if v, err := next.Reserve(ctx); err != nil || v != nil {
		t.Fatal(v, err)
	}
	ready(t, next)
	third := reserveOne(t, next)
	if third.Dispatch.ReservedUsage[api.HTTPRequests] != 10 {
		t.Fatal(third)
	}
	g, err := (Store{DB: c.db}).Group(ctx, "scratch-discovery")
	if err != nil || g.FairnessReservedUsage != 740 {
		t.Fatal(g, err)
	}
	if err = next.Report(ctx, reportFor(third, "succeeded", 1, 7, 500)); err != nil {
		t.Fatal(err)
	}
	expectEstimate(t, next, durationMetric, 3, 1.384)
}

func TestWindowRolloverAndCancellation(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	ref := submit(t, s, "rollover")
	d := reserveOne(t, c)
	if err := c.Report(ctx, reportFor(d, "running", 1, 3, 30)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.db.ExecContext(ctx, `UPDATE scheduler.resource_pools SET window_started_at=now()-interval '2 days',
        window_ends_at=now()-interval '1 day' WHERE mode='window'`); err != nil {
		t.Fatal(err)
	}
	if v, err := c.Reserve(ctx); err != nil || v != nil {
		t.Fatal(v, err)
	}
	expectBalance(t, c, 4, 0, 1, 0)
	if err := c.Report(ctx, reportFor(d, "cancelled", 2, 6, 80)); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, c, 0, 3, 0, 80)
	v, err := s.GetTask(ctx, ref.TaskID)
	if err != nil || v.Status != api.TaskCancelled || v.ActualUsage[api.HTTPRequests] != 6 || v.ActualDurationMS != nil {
		t.Fatal(v, err)
	}
}

func TestPendingSnapshotAfterConcurrentWriteback(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	ready(t, c)
	submit(t, site, "in-flight")
	d := reserveOne(t, c)
	id := d.Dispatch.DispatchID
	page, err := c.pendingPage(ctx, "00000000-0000-0000-0000-000000000000", d.Target.ExecutorID)
	if err != nil || len(page) != 1 || page[0].id != id {
		t.Fatal(page, err)
	}
	if _, err = c.Record(ctx, id, api.Accepted); err != nil {
		t.Fatal(err)
	}
	if pending, err := c.StillPending(ctx, page[0].id); err != nil || pending {
		t.Fatal("旧分页快照不能再次触发查询", pending, err)
	}
}
