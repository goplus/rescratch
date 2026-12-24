package postgres

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

func noPending(t testing.TB) *recoveryAdapter {
	t.Helper()
	a := &recoveryAdapter{}
	a.inspect = func(context.Context, api.Target, string) (api.Disposition, error) {
		t.Fatal("unexpected pending attempt")
		return api.Unknown, nil
	}
	return a
}

func TestForecastOverflowIsolatedAcrossTakeover(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	large := specFor("overflow")
	large.EstimatedUsage[api.DownloadBytes] = math.MaxInt64
	large.ExpectedValue = 1000
	blocked, err := s.SubmitTask(ctx, large)
	if err != nil {
		t.Fatal(err)
	}
	normal := submit(t, s, "valid")
	if _, err = c.db.ExecContext(ctx, `INSERT INTO scheduler.estimator_states
 (scope_type,scope_id,metric,estimate,alpha,sample_count,model_version)
 VALUES ('task_type',$1,'download_bytes',2,0.2,1,'v1')`, kind); err != nil {
		t.Fatal(err)
	}
	v := reserveOne(t, c)
	if v.Dispatch.TaskID != normal.TaskID {
		t.Fatal(v)
	}
	if err = c.Report(ctx, reportFor(v, "succeeded", 1, 1, 10)); err != nil {
		t.Fatal(err)
	}
	if d, err := c.Reserve(ctx); err != nil || d != nil {
		t.Fatal(d, err)
	}
	next, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Recover(ctx, noPending(t)); err != nil {
		t.Fatal(err)
	}
	ready(t, next)
	after := submit(t, s, "after")
	if got := reserveOne(t, next); got.Dispatch.TaskID != after.TaskID {
		t.Fatal(got)
	}
	if snap, err := s.GetTask(ctx, blocked.TaskID); err != nil || snap.Status != api.TaskQueued {
		t.Fatal(snap, err)
	}
}

func TestUsageOverflowStillReleases(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	ref := submit(t, s, "overflow")
	retry := reportFor(reserveOne(t, c), "failed", 1, 1, 10)
	retry.RetryAt = new(dbNow(t, c).Add(-time.Second))
	retry.ActualUsage[api.DownloadBytes] = math.MaxInt64
	if err := c.Report(ctx, retry); err != nil {
		t.Fatal(err)
	}
	done := reportFor(reserveOne(t, c), "succeeded", 1, 2, 20)
	done.ActualUsage[api.DownloadBytes] = 1
	if err := c.Report(ctx, done); err != nil {
		t.Fatal(err)
	}
	snap, err := s.GetTask(ctx, ref.TaskID)
	if err != nil || snap.Status != api.TaskSucceeded || snap.ActualUsage[api.HTTPRequests] != 3 {
		t.Fatal(snap, err)
	}
	if _, ok := snap.ActualUsage[api.DownloadBytes]; ok {
		t.Fatal("inexact total", snap)
	}
	var sum string
	if err = c.db.QueryRowContext(ctx, `SELECT sum((actual_usage->>'download_bytes')::numeric)::text FROM scheduler.task_attempts`).Scan(&sum); err != nil || sum != "9223372036854775808" {
		t.Fatal(sum, err)
	}
	expectBalance(t, c, 0, 3, 0, 30)
}

func TestRetryBoundAndWindowMismatch(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	submit(t, s, "backoff")
	d := reserveOne(t, c)
	r := reportFor(d, "failed", 1, 3, 10)
	r.ErrorCode = "RATE_LIMITED"
	r.ScopeID = "scratch-api"
	r.RetryAt = new(time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC))
	if _, err := c.db.ExecContext(ctx, `UPDATE scheduler.resource_pools SET window_started_at=window_started_at-interval '1 hour' WHERE mode='window'`); err != nil {
		t.Fatal(err)
	}
	if err := c.Report(ctx, r); !errors.Is(err, ErrInvalidReport) {
		t.Fatal(err)
	}
	if _, err := c.db.ExecContext(ctx, `UPDATE scheduler.resource_pools SET window_started_at=window_started_at+interval '1 hour' WHERE mode='window'`); err != nil {
		t.Fatal(err)
	}
	if err := c.Report(ctx, r); err != nil {
		t.Fatal(err)
	}
	var valid bool
	if err := c.db.QueryRowContext(ctx, `SELECT retry_at=cooldown_until AND retry_at BETWEEN now()+interval '59 minutes' AND now()+interval '1 hour'
    FROM scheduler.tasks,scheduler.resource_pools WHERE scheduler.resource_pools.id='scratch-rps'`).Scan(&valid); err != nil || !valid {
		t.Fatal(valid, err)
	}
}

func TestConcurrentReconcileAndReport(t *testing.T) {
	for _, status := range []api.Disposition{api.Accepted, api.Rejected} {
		c, s := fixture(t)
		ctx := t.Context()
		ready(t, c)
		submit(t, s, "racing")
		v := reserveOne(t, c)
		final := reportFor(v, "succeeded", 1, 1, 70)
		a := &recoveryAdapter{final: &final}
		a.inspect = func(context.Context, api.Target, string) (api.Disposition, error) {
			return status, c.Report(ctx, final)
		}
		if err := c.ReconcilePending(ctx, a); err != nil {
			t.Fatal(status, err)
		}
		if err := c.applyReport(ctx, final, true); err != nil {
			t.Fatal(err)
		}
		if err := c.Report(ctx, final); !errors.Is(err, ErrStaleReport) {
			t.Fatal(err)
		}
		expectBalance(t, c, 0, 1, 0, 70)
	}
}

func TestHeartbeatLockAndEpoch(t *testing.T) {
	c, _ := fixture(t)
	ctx := t.Context()
	h := ready(t, c)
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := c.lockState(ctx, tx); err != nil {
		t.Fatal(err)
	}
	fast, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	h.Sequence++
	if err := c.Heartbeat(fast, h); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	next, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Recover(ctx, noPending(t)); err != nil {
		t.Fatal(err)
	}
	if err = next.Recover(ctx, noPending(t)); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if err = c.Heartbeat(ctx, h); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	reg := api.ExecutorRegistration{
		ExecutorID:      "node",
		Endpoint:        "local",
		MaxConcurrency:  1,
		TaskTypes:       []string{kind},
		ResourcePoolIDs: []string{"scratch-rps", "scratch-daily", "scratch-projects"},
	}
	if _, err = c.RegisterExecutor(ctx, reg); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if _, err = c.Record(ctx, "00000000-0000-0000-0000-000000000001", api.Accepted); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
}

func TestForecastPublicationCoalesces(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	for _, id := range []string{"a", "b", "c", "d"} {
		submit(t, s, id)
	}
	d := reserveOne(t, c)
	if err := c.Report(ctx, reportFor(d, "succeeded", 1, 70, 10)); err != nil {
		t.Fatal(err)
	}
	d = reserveOne(t, c)
	if d.Dispatch.ReservedUsage[api.HTTPRequests] != 11 {
		t.Fatal(d)
	}
	if err := c.Report(ctx, reportFor(d, "succeeded", 1, 7, 10)); err != nil {
		t.Fatal(err)
	}
	d = reserveOne(t, c)
	if d.Dispatch.ReservedUsage[api.HTTPRequests] != 11 {
		t.Fatal("unpublished estimate applied", d)
	}
	if _, err := c.Record(ctx, d.Dispatch.DispatchID, api.Rejected); err != nil {
		t.Fatal(err)
	}
	if v, err := c.Reserve(ctx); err != nil || v == nil {
		t.Fatal(v, err)
	} else if _, err = c.Record(ctx, v.Dispatch.DispatchID, api.Rejected); err != nil {
		t.Fatal(err)
	}
	c.nextForecast = time.Time{}
	if v := reserveOne(t, c); v.Dispatch.ReservedUsage[api.HTTPRequests] != 10 {
		t.Fatal(v)
	}
}

func TestAccountingRecoveryParity(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	submit(t, s, "prior")
	if err := c.Report(ctx, reportFor(reserveOne(t, c), "succeeded", 1, 7, 40)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.db.ExecContext(ctx, `UPDATE scheduler.scheduling_groups SET fairness_window_started_at=clock_timestamp(),fairness_settled_usage=0`); err != nil {
		t.Fatal(err)
	}
	submit(t, s, "current")
	if err := c.Report(ctx, reportFor(reserveOne(t, c), "succeeded", 1, 7, 80)); err != nil {
		t.Fatal(err)
	}
	submit(t, s, "running")
	if err := c.Report(ctx, reportFor(reserveOne(t, c), "running", 1, 3, 30)); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, c, 4, 17, 1, 80)
	if _, err := c.db.ExecContext(ctx, `UPDATE scheduler.scheduling_groups SET fairness_settled_usage=0,fairness_reserved_usage=0;
 UPDATE scheduler.resource_pools SET reserved=0`); err != nil {
		t.Fatal(err)
	}
	next, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	a := &recoveryAdapter{}
	a.inspect = func(context.Context, api.Target, string) (api.Disposition, error) { return api.Unknown, nil }
	if err = next.Recover(ctx, a); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, next, 4, 17, 1, 80)
}

// 在独立 PostgreSQL 测试库预装一万条等待任务，连续提交结算并领取下一条。
func BenchmarkBacklogFeedback(b *testing.B) {
	c, _ := fixture(b)
	ctx := b.Context()
	ready(b, c)
	if _, err := c.db.ExecContext(ctx, `INSERT INTO scheduler.tasks
 (submitter,work_key,task_type,input_digest,payload,group_id,expected_value,eligible_at,estimated_usage)
 SELECT 'site',i::text,$1,repeat('a',64),'{}','scratch-discovery',1,now(),'{"http_requests":7}'
 FROM generate_series(1,10000) AS i`, kind); err != nil {
		b.Fatal(err)
	}
	d := reserveOne(b, c)
	b.ReportAllocs()
	for b.Loop() {
		if err := c.Report(ctx, reportFor(d, "succeeded", 1, 10, 500)); err != nil {
			b.Fatal(err)
		}
		d = reserveOne(b, c)
	}
}

func TestPendingDispatchPagination(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ready(t, c)
	submit(t, s, "seed")
	original := reserveOne(t, c)
	// 复制原节点和派发引用，模拟事故后超过一页的未知派发。
	_, err := c.db.ExecContext(ctx, `WITH tasks AS (
 INSERT INTO scheduler.tasks (submitter,work_key,task_type,input_digest,payload,group_id,expected_value,eligible_at,status)
 SELECT 'site',i::text,$1,repeat('a',64),'{}','scratch-discovery',1,now(),'leased'
 FROM generate_series(1,$2::int) AS i RETURNING id
 ) INSERT INTO scheduler.task_attempts (task_id,attempt_no,executor_id,dispatch_id,lease_id,status,
 effective_usage,effective_duration_ms,reserved_usage,reservation_refs)
 SELECT t.id,1,a.executor_id,gen_random_uuid(),gen_random_uuid(),'unknown',a.effective_usage,
 a.effective_duration_ms,a.reserved_usage,a.reservation_refs FROM tasks t CROSS JOIN scheduler.task_attempts a
 WHERE a.dispatch_id=$3`, kind, reconcilePageSize, original.Dispatch.DispatchID)
	if err != nil {
		t.Fatal(err)
	}
	c.db.SetMaxOpenConns(1)
	seen := map[string]bool{}
	a := &recoveryAdapter{}
	a.inspect = func(_ context.Context, target api.Target, id string) (api.Disposition, error) {
		if target != original.Target || seen[id] {
			t.Fatal("wrong session or duplicate", id)
		}
		seen[id] = true
		return api.Unknown, nil
	}
	if err = c.ReconcilePending(ctx, a); err != nil || len(seen) != reconcilePageSize+1 {
		t.Fatal(len(seen), err)
	}
}

func TestAcceptFinalRequiresOriginalExecutorAndSequence(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	c.policy.LeaseTTL = time.Hour
	ready(t, c)
	submit(t, s, "confirmed")
	v := reserveOne(t, c)
	if v.Dispatch.LeaseExpiresAt == nil || v.Dispatch.LeaseExpiresAt.Sub(dbNow(t, c)) < 59*time.Minute {
		t.Fatal(v)
	}
	r := reportFor(v, "succeeded", 3, 1, 70)
	accept := func(r api.ExecutionReport) error {
		return c.AcceptFinal(ctx, v.Target.ExecutorID, v.Target.Endpoint, r)
	}
	if err := c.AcceptFinal(ctx, "wrong", v.Target.Endpoint, r); !errors.Is(err, ErrStaleReport) {
		t.Fatal(err)
	}
	if err := c.AcceptFinal(ctx, v.Target.ExecutorID, "unexpected", r); !errors.Is(err, ErrStaleReport) {
		t.Fatal(err)
	}
	original := r
	r.State = api.AttemptRunning
	if !errors.Is(accept(r), ErrInvalidReport) {
		t.Fatal("接收了进度报告")
	}
	ready(t, c)
	for range 2 {
		if err := accept(original); err != nil {
			t.Fatal(err)
		}
		expectBalance(t, c, 0, 1, 0, 70)
	}
	r = original
	r.Sequence++
	if err := accept(r); !errors.Is(err, ErrStaleReport) {
		t.Fatal(err)
	}
	r = original
	r.State = api.AttemptFailed
	if err := accept(r); !errors.Is(err, ErrStaleReport) {
		t.Fatal(err)
	}
}
