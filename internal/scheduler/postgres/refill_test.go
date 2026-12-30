package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

func TestRefillReadyRejectsInvalidWatermarks(t *testing.T) {
	c, _ := fixture(t)
	if _, err := c.RefillReady(t.Context(), 10, 5, 1, 20, nil); err == nil {
		t.Fatal("invalid watermark accepted")
	}
	if _, err := c.RefillReady(t.Context(), 1, 2, 0, 2, nil); err == nil {
		t.Fatal("invalid batch size accepted")
	}
}

func TestRefillReadySkipsWhenWatermarkIsMet(t *testing.T) {
	c, _ := fixture(t)
	if _, err := c.RefillReady(t.Context(), 0, 2, 1, 2, nil); err != nil {
		t.Fatal(err)
	}
}

func TestRefillReadyQueuesReservedTask(t *testing.T) {
	c, site := fixture(t)
	h := ready(t, c)
	submit(t, site, "refill-task")
	n, err := c.RefillReady(t.Context(), 1, 1, 1, 2, map[string]string{"node": h.SessionID})
	if err != nil || n != 1 {
		t.Fatalf("refill = %d %v", n, err)
	}
	if got := c.ReadyQueue().Depth(); got != 1 {
		t.Fatalf("ready depth = %d", got)
	}
	var status string
	if err := c.db.QueryRowContext(t.Context(), `SELECT status FROM scheduler.tasks WHERE work_key='refill-task'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "ready" {
		t.Fatalf("task status = %s", status)
	}
}

func TestActiveSessionsFiltersUnhealthyExecutors(t *testing.T) {
	c, _ := fixture(t)
	ready(t, c)
	sessions, err := c.ActiveSessions(t.Context())
	if err != nil || sessions["node"] == "" {
		t.Fatalf("active sessions = %#v %v", sessions, err)
	}
	if _, err := c.db.ExecContext(t.Context(), `UPDATE scheduler.executors SET last_heartbeat_at=clock_timestamp()-interval '1 hour'`); err != nil {
		t.Fatal(err)
	}
	sessions, err = c.ActiveSessions(t.Context())
	if err != nil || len(sessions) != 0 {
		t.Fatalf("stale sessions = %#v %v", sessions, err)
	}
}

func TestReadyRefillRestoreAndSettle(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	h := ready(t, c)
	spec := specFor("restore")
	spec.Payload = []byte(`{"project_id":42}`)
	ref, err := site.SubmitTask(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := c.RefillReady(ctx, 1, 2, 1, 2, nil); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	q := c.ReadyQueue()
	if !q.CapacityReached(0) || !q.CapacityReached(1) || q.CapacityReached(2) {
		t.Fatal("队列容量判断错误")
	}
	if n, err := c.RefillReady(ctx, 1, 2, 1, 2, nil); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if err := c.restoreReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.enqueuePersistedReady(ctx); err != nil || q.Depth() != 1 {
		t.Fatal(q.Depth(), err)
	}
	id := api.PullIdentity{ExecutorID: h.ExecutorID, SessionID: h.SessionID}
	batch, err := q.Pull(ctx, id, api.PullRequest{MaxItems: 1}, "restore")
	if err != nil || len(batch.Items) != 1 || batch.Items[0].ProjectID != 42 || batch.Items[0].ItemID != ref.TaskID {
		t.Fatal(batch, err)
	}
	// 补载不能把正在领取的项目重新交给其他执行器。
	if err := c.enqueuePersistedReady(ctx); err != nil || q.Depth() != 0 || !q.Contains(ref.TaskID) {
		t.Fatal(err, q.Depth())
	}
	req := api.PushRequest{Reports: []api.PushReport{{ItemID: ref.TaskID, LeaseID: batch.Items[0].LeaseID, State: api.PushSucceeded}}}
	result, err := c.Push(ctx, id, "first", req)
	if err != nil || len(result.Accepted) != 1 || q.Contains(ref.TaskID) {
		t.Fatal(result, err)
	}
	result, err = c.Push(ctx, id, "again", req)
	if err != nil || len(result.Duplicate) != 1 {
		t.Fatal(result, err)
	}
	checkHolds(t, c.db, 0)
}

func TestReadyConcurrentReloadAfterCommit(t *testing.T) {
	c, site := fixture(t)
	ready(t, c)
	ref := submit(t, site, "duplicate")
	ctx := t.Context()
	// 模拟数据库刚提交时，恢复流程先于填充器写入同一条记录。
	_, err := c.ReserveReadyBatch(ctx, ReserveOptions{Limit: 1, Observe: func(stage string, _ time.Time) {
		if stage == "commit" {
			if err := c.enqueuePersistedReady(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}})
	if !errors.Is(err, scheduler.ErrReadyItemDuplicate) || c.ready.Depth() != 1 || !c.ready.Contains(ref.TaskID) {
		t.Fatal(err, c.ready.Depth())
	}
}

func TestReadyRefillCancelled(t *testing.T) {
	c, _ := fixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, sessions := range []map[string]string{nil, {}} {
		if n, err := c.RefillReady(ctx, 1, 1, 1, 1, sessions); n != 0 || !errors.Is(err, context.Canceled) {
			t.Fatal(n, err)
		}
	}
	if err := c.enqueuePersistedReady(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
