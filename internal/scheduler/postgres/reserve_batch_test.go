package postgres

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/lib/pq"
)

func batchSQL(t *testing.T, c *Core, q string) {
	t.Helper()
	if _, err := c.db.ExecContext(t.Context(), q); err != nil {
		t.Fatal(err)
	}
}

func TestReserveBatchRecheckAndLimits(t *testing.T) {
	c, site := fixture(t)
	h := ready(t, c)
	batchSQL(t, c, "UPDATE scheduler.executors SET max_concurrency=4")
	for i := range 6 {
		submit(t, site, fmt.Sprint(i))
	}
	opt := ReserveOptions{Limit: 8, Sessions: map[string]string{"node": h.SessionID}, Remaining: map[string]int{"node": 3}}
	stages := map[string]int{}
	opt.Observe = func(stage string, _ time.Time) {
		stages[stage]++
		if stage == "select_task" {
			// 模拟初选结束后其他事务缩减预算，锁后最多只能再派两张。
			batchSQL(t, c, "UPDATE scheduler.resource_pools SET capacity=14 WHERE id='scratch-daily'")
		}
	}
	ds, err := c.ReserveBatch(t.Context(), opt)
	if err != nil || len(ds) != 2 || opt.Remaining["node"] != 3 {
		t.Fatal(ds, err)
	}
	checkHolds(t, c.db, 2)
	for _, stage := range []string{"lock_state", "lock_task", "lock_group", "lock_executor", "lock_pool", "write_reservation", "lock_event", "write_event", "commit"} {
		if stages[stage] != 1 {
			t.Fatal(stage, stages)
		}
	}
	opt.Observe = nil
	try := func(n int) {
		t.Helper()
		ds, err := c.ReserveBatch(t.Context(), opt)
		if err != nil || len(ds) != n {
			t.Fatal(len(ds), err)
		}
	}
	try(0)
	batchSQL(t, c, "UPDATE scheduler.resource_pools SET capacity=70 WHERE id='scratch-daily'")
	opt.Remaining["node"] = 0
	try(0)
	opt.Remaining["node"] = 1
	try(1)
	opt.Remaining = nil
	try(1)
	try(0)
	checkHolds(t, c.db, 4)
}

func TestReserveBatchRollbackAndRecovery(t *testing.T) {
	c, site := fixture(t)
	ready(t, c)
	batchSQL(t, c, `UPDATE scheduler.executors SET max_concurrency=4;
 ALTER TABLE scheduler.events ADD CONSTRAINT block_dispatch CHECK(event_type<>'attempt_dispatched')`)
	for i := range 4 {
		submit(t, site, fmt.Sprint(i))
	}
	ctx := t.Context()
	opt := ReserveOptions{Limit: 8}
	if ds, err := c.ReserveBatch(ctx, opt); err == nil || len(ds) != 0 {
		t.Fatal(ds, err)
	}
	checkHolds(t, c.db, 0)
	batchSQL(t, c, "ALTER TABLE scheduler.events DROP CONSTRAINT block_dispatch")
	ds, err := c.ReserveBatch(ctx, opt)
	if err != nil || len(ds) != 4 {
		t.Fatal(len(ds), err)
	}
	checkHolds(t, c.db, 4)
	var events []string
	if err = c.db.QueryRow("SELECT array_agg(attempt_id ORDER BY sequence) FROM scheduler.events WHERE event_type='attempt_dispatched'").Scan(pq.Array(&events)); err != nil {
		t.Fatal(err)
	}
	var want []string
	next, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	for _, d := range ds {
		want = append(want, d.Dispatch.AttemptID)
		if ok, err := next.StillPending(ctx, d.Dispatch.DispatchID); err != nil || !ok {
			t.Fatal(d, err)
		}
	}
	if !slices.Equal(events, want) {
		t.Fatal(events, want)
	}
	if _, err = c.ReserveBatch(ctx, opt); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if more, err := next.ReserveBatch(ctx, opt); err != nil || len(more) != 0 {
		t.Fatal(more, err)
	}
	checkHolds(t, c.db, 4)
}

func TestReserveBatchFairnessAndCredit(t *testing.T) {
	c, site := fixture(t)
	ready(t, c)
	batchSQL(t, c, `UPDATE scheduler.executors SET max_concurrency=4;
 UPDATE scheduler.scheduling_groups SET weight=1,max_concurrency=4;
 UPDATE scheduler.scheduler_state SET emergency_credit=1,urgent_slack_ms=60000`)
	// 两组进度相同时首扫按组名优先。复访临期先插队，之后首扫按公平进度追平并在平局时再获选。
	var ids []string
	for i := range 4 {
		spec := specFor(fmt.Sprint(i))
		spec.EligibleAt = spec.EligibleAt.Add(time.Duration(i) * time.Second)
		if i%2 == 1 {
			spec.Group = "scratch-refresh"
		}
		if i == 1 {
			spec.DueAt = new(dbNow(t, c).Add(30 * time.Second))
		}
		ref, err := site.SubmitTask(t.Context(), spec)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, ref.TaskID)
	}
	ds, err := c.ReserveBatch(t.Context(), ReserveOptions{Limit: 4})
	if err != nil || len(ds) != 4 {
		t.Fatal(len(ds), err)
	}
	for i, want := range []int{1, 0, 2, 3} {
		if ds[i].Dispatch.TaskID != ids[want] {
			t.Fatalf("第 %d 张选错，得到 %s，预期 %s", i, ds[i].Dispatch.TaskID, ids[want])
		}
	}
	var ok bool
	if err = c.db.QueryRow("SELECT emergency_credit=0 AND normal_dispatch_count=3 FROM scheduler.scheduler_state").Scan(&ok); err != nil || !ok {
		t.Fatal(ok, err)
	}
	checkHolds(t, c.db, 4)
}

func TestReserveBatchCapAndPool(t *testing.T) {
	c, site := fixture(t)
	h := register(t, c)
	h.Capacity.Slots = new(int64(16))
	if err := c.Heartbeat(t.Context(), h); err != nil {
		t.Fatal(err)
	}
	batchSQL(t, c, `UPDATE scheduler.executors SET max_concurrency=16;
 UPDATE scheduler.scheduling_groups SET max_concurrency=16;
 UPDATE scheduler.resource_pools SET capacity=9 WHERE mode='concurrency'`)
	for i := range 11 {
		submit(t, site, fmt.Sprint(i))
	}
	for _, tc := range []struct{ limit, want int }{{0, 0}, {16, 8}, {8, 1}, {8, 0}} {
		ds, err := c.ReserveBatch(t.Context(), ReserveOptions{Limit: tc.limit})
		if err != nil || len(ds) != tc.want {
			t.Fatal(tc, len(ds), err)
		}
	}
	checkHolds(t, c.db, 9)
}

// 用同一组任务和槽位测量预留事务，排除提交任务、HTTP 发送和报告回收耗时。
func TestReserveCost(t *testing.T) {
	if os.Getenv("RESERVE_COST") == "" {
		t.Skip("未启用预留压测")
	}
	for _, size := range []int{1, 8} {
		c, site := fixture(t)
		h := register(t, c)
		h.Capacity.Slots = new(int64(64))
		if err := c.Heartbeat(t.Context(), h); err != nil {
			t.Fatal(err)
		}
		batchSQL(t, c, `UPDATE scheduler.executors SET max_concurrency=64;
 UPDATE scheduler.scheduling_groups SET max_concurrency=64,queue_capacity=1000;
 UPDATE scheduler.resource_pools SET capacity=64 WHERE mode='concurrency'`)
		for i := range 64 {
			submit(t, site, fmt.Sprint(i))
		}
		start := time.Now()
		for range 64 / size {
			ds, err := c.ReserveBatch(t.Context(), ReserveOptions{Limit: size})
			if err != nil || len(ds) != size {
				t.Fatal(len(ds), err)
			}
		}
		t.Logf("批量上限 %d，单张平均 %s", size, time.Since(start)/64)
		checkHolds(t, c.db, 64)
	}
}
