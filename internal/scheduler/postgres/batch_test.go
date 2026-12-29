package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

func TestBatchRollbackReplayAndSharedEpoch(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	ready(t, c)
	if _, err := c.db.Exec("UPDATE scheduler.executors SET max_concurrency=4"); err != nil {
		t.Fatal(err)
	}
	submit(t, site, "first")
	submit(t, site, "second")
	a, b := reserveOne(t, c), reserveOne(t, c)
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = c.lockState(ctx, tx); err != nil {
		t.Fatal(err)
	}
	// 模拟预留持有全局行锁。进度和终态只检查代次，可在预留提交前完成。
	fast, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err = c.Report(fast, reportFor(a, "running", 1, 3, 10)); err != nil {
		t.Fatal(err)
	}
	batch := []api.ExecutionReport{reportFor(a, "succeeded", 2, 14, 200), reportFor(b, "succeeded", 2, 7, 300)}
	apply := func() error { return c.AcceptFinalBatch(fast, "node", "local", batch) }
	batch[1].SessionID = "wrong"
	if err = apply(); !errors.Is(err, ErrStaleReport) {
		t.Fatal(err)
	}
	expectBalance(t, c, 11, 3, 2, 0)
	batch[1].SessionID = b.Target.SessionID
	for range 2 {
		if err = apply(); err != nil {
			t.Fatal(err)
		}
		expectBalance(t, c, 0, 21, 0, 500)
		expectEstimate(t, c, api.HTTPRequests, 2, 1.16)
	}
	var events int
	if err = c.db.QueryRow("SELECT count(*) FROM scheduler.events WHERE event_type='task_succeeded'").Scan(&events); err != nil || events != 2 {
		t.Fatal(events, err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	next, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	if err = apply(); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
}

func TestBatchWindowAndValidation(t *testing.T) {
	c, site := fixture(t)
	ready(t, c)
	submit(t, site, "window")
	d := reserveOne(t, c)
	ctx := t.Context()
	r := reportFor(d, "running", 1, 3, 10)
	for _, bad := range [][]api.ExecutionReport{nil, {r}, make([]api.ExecutionReport, ReportBatchSize+1)} {
		if err := c.AcceptFinalBatch(ctx, "node", "local", bad); !errors.Is(err, ErrInvalidReport) {
			t.Fatal(err)
		}
	}
	if err := c.Report(ctx, r); err != nil {
		t.Fatal(err)
	}
	if _, err := c.db.Exec(`UPDATE scheduler.resource_pools SET window_started_at=now()-interval '2 days',window_ends_at=now()-interval '1 day' WHERE mode='window';
 UPDATE scheduler.scheduling_groups SET fairness_window_started_at=now()-interval '2 days',fairness_settled_usage=50`); err != nil {
		t.Fatal(err)
	}
	// 模拟跨窗时保留原派发指向的窗口起点。
	if err := c.AcceptFinalBatch(ctx, "node", "local", []api.ExecutionReport{reportFor(d, "succeeded", 2, 5, 40)}); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, c, 0, 2, 0, 40)
}
