package postgres

import (
	"testing"

	api "github.com/goplus/rescratch/api/scheduler"
)

func TestForecastRefreshAndRestart(t *testing.T) {
	c, s := fixture(t)
	ctx := t.Context()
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
	if err = next.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	expectBalance(t, next, 0, 77, 0, 5500)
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
	ref := submit(t, s, "rollover")
	d := reserveOne(t, c)
	if err := c.Report(ctx, reportFor(d, "running", 1, 3, 30)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.db.ExecContext(ctx, `UPDATE scheduler.resource_pools SET window_started_at=now()-interval '2 days',
        window_ends_at=now()-interval '1 day' WHERE mode='window'`); err != nil {
		t.Fatal(err)
	}
	if v, err := c.claimOne(ctx); err != nil || v != nil {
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
