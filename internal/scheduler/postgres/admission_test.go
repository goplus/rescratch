package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

func TestObsoleteTaskDoesNotBlockOrLoseExpiry(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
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
	v, err := c.claimOne(ctx)
	if err != nil || v == nil || v.Dispatch.TaskID != normal.TaskID {
		t.Fatal(v, err)
	}
	for id, want := range map[string]api.TaskStatus{ref.TaskID: api.TaskExpired, stale.TaskID: api.TaskQueued} {
		if got, err := s.GetTask(ctx, id); err != nil || got.Status != want {
			t.Fatal(id, got, err)
		}
	}
	if v, err = c.claimOne(ctx); err != nil || v != nil {
		t.Fatal(v, err)
	}
}

func TestQueueHoldsReturnCapacity(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	if _, err := c.db.ExecContext(ctx, "UPDATE scheduler.scheduling_groups SET queue_capacity=1"); err != nil {
		t.Fatal(err)
	}
	a := submit(t, s, "first")
	v, err := c.claimOne(ctx)
	if err != nil || v == nil {
		t.Fatal(err)
	}
	var full *api.QueueFullError
	if _, err = s.SubmitTask(ctx, specFor("second")); !errors.As(err, &full) {
		t.Fatal(err)
	}
	if ref, err := s.SubmitTask(ctx, specFor("first")); err != nil || !ref.Reused || ref.TaskID != a.TaskID {
		t.Fatal(ref, err)
	}
	checkHolds(t, c.db, 1)
}

func TestInvalidSiteAndDispatchIDs(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	_, get := s.GetTask(ctx, "bad")
	_, watch := s.WatchEvents(ctx, api.EventCursor{SubscriptionID: "updates", Cursor: "bad"})
	_, lookup := c.Lookup(ctx, "bad")
	for _, err := range []error{get, watch, lookup} {
		if !errors.Is(err, ErrInvalidID) {
			t.Fatal(err)
		}
	}
}

func TestAdmissionAndReceiptLockScope(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	submit(t, s, "first")
	v, err := c.claimOne(ctx)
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
	if err = c.Report(fast, reportFor(v, "running", 1, 1, 1)); err != nil {
		t.Fatal(err)
	}
	blocked, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if _, err = c.claimOne(blocked); err == nil || c.queue != q {
		t.Fatal("lost queue while waiting for lock", err)
	}
}

// 用延迟到 COMMIT 的约束模拟提交报错。此时不能发送，也不能丢掉对账身份。
func TestCommitErrorKeepsDispatchID(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
	ref := submit(t, s, "uncertain")
	_, err := c.db.ExecContext(ctx, `CREATE FUNCTION scheduler.fail_commit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'reservation commit failed'; END $$;
 CREATE CONSTRAINT TRIGGER fail_commit AFTER INSERT ON scheduler.task_attempts
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION scheduler.fail_commit()`)
	if err != nil {
		t.Fatal(err)
	}
	v, err := c.claimOne(ctx)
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
	if _, err := c.db.ExecContext(ctx, `UPDATE scheduler.resource_pools SET resource='upload_bytes' WHERE mode='window'`); err != nil {
		t.Fatal(err)
	}
	submit(t, s, "missing")
	if v, err := c.claimOne(ctx); err != nil || v != nil {
		t.Fatal(v, err)
	}
	spec := specFor("ok")
	spec.EstimatedUsage[api.UploadBytes] = 1
	want, err := s.SubmitTask(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := c.claimOne(ctx); err != nil || v == nil || v.Dispatch.TaskID != want.TaskID {
		t.Fatal(v, err)
	}
	c.policy.Capacities[spec.Group] = scheduler.Estimate{Usage: api.ResourceVector{api.UploadBytes: 10}}
	spec.WorkKey = "zero"
	spec.EstimatedUsage[api.UploadBytes] = 0
	if _, err = s.SubmitTask(ctx, spec); err == nil {
		t.Fatal("accepted zero cost")
	}
}
