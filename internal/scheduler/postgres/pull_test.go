package postgres

import (
	"context"
	"errors"
	"testing"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

func TestPullPersistsLeaseAndIsIdempotent(t *testing.T) {
	c, site := fixture(t)
	submit(t, site, "pull")
	if n, err := c.ReserveReadyBatch(t.Context(), ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatalf("reserve ready = %d %v", n, err)
	}
	identity := api.PullIdentity{ExecutorID: "node", SessionID: "session"}
	request := api.PullRequest{MaxItems: 1}
	first, err := c.Pull(t.Context(), identity, request, "pull-1")
	if err != nil || len(first.Items) != 1 {
		t.Fatalf("pull = %#v %v", first, err)
	}
	replay, err := c.Pull(t.Context(), identity, request, "pull-1")
	if err != nil || replay.Items[0].ItemID != first.Items[0].ItemID {
		t.Fatalf("replay = %#v %v", replay, err)
	}
	if _, err := c.Pull(t.Context(), identity, api.PullRequest{MaxItems: 2}, "pull-1"); !errors.Is(err, scheduler.ErrPullIdempotencyReuse) {
		t.Fatalf("reuse error = %v", err)
	}
	var taskStatus, attemptStatus string
	if err := c.db.QueryRowContext(t.Context(), `SELECT t.status,a.status FROM scheduler.tasks t JOIN scheduler.task_attempts a ON a.task_id=t.id WHERE t.work_key='pull'`).Scan(&taskStatus, &attemptStatus); err != nil {
		t.Fatal(err)
	}
	if taskStatus != string(api.TaskLeased) || attemptStatus != string(api.AttemptAccepted) {
		t.Fatalf("statuses = %s/%s", taskStatus, attemptStatus)
	}
}

func TestPullRejectsInvalidIdentityAndRequest(t *testing.T) {
	c, _ := fixture(t)
	if _, err := c.Pull(t.Context(), api.PullIdentity{}, api.PullRequest{MaxItems: 1}, "key"); err == nil {
		t.Fatal("invalid identity accepted")
	}
	if _, err := c.Pull(t.Context(), api.PullIdentity{ExecutorID: "e", SessionID: "s"}, api.PullRequest{}, "key"); err == nil {
		t.Fatal("invalid request accepted")
	}
}

func TestPullTransactionFailureReturnsItems(t *testing.T) {
	c, site := fixture(t)
	submit(t, site, "pull-return")
	if n, err := c.ReserveReadyBatch(t.Context(), ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatalf("reserve ready = %d %v", n, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Pull(ctx, api.PullIdentity{ExecutorID: "node", SessionID: "session"}, api.PullRequest{MaxItems: 1}, "cancelled-pull"); err == nil {
		t.Fatal("cancelled pull succeeded")
	}
	if depth := c.ReadyQueue().Depth(); depth != 1 {
		t.Fatalf("ready depth after rollback = %d", depth)
	}
}

func TestRecoverReadyLeasesQueuesExpiredTask(t *testing.T) {
	c, site := fixture(t)
	submit(t, site, "expired-pull")
	if n, err := c.ReserveReadyBatch(t.Context(), ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatalf("reserve ready = %d %v", n, err)
	}
	identity := api.PullIdentity{ExecutorID: "node", SessionID: "session"}
	if _, err := c.Pull(t.Context(), identity, api.PullRequest{MaxItems: 1}, "expired-key"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.db.ExecContext(t.Context(), `UPDATE scheduler.task_attempts SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE settled_at IS NULL`); err != nil {
		t.Fatal(err)
	}
	if err := c.RecoverReadyLeases(t.Context()); err != nil {
		t.Fatal(err)
	}
	var taskStatus string
	if err := c.db.QueryRowContext(t.Context(), `SELECT status FROM scheduler.tasks WHERE work_key='expired-pull'`).Scan(&taskStatus); err != nil {
		t.Fatal(err)
	}
	if taskStatus != string(api.TaskQueued) {
		t.Fatalf("status = %s", taskStatus)
	}
}

func TestSharedQueueAcrossTakeover(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	for _, key := range []string{"one", "two", "three"} {
		submit(t, site, key)
	}
	if n, err := c.RefillReady(ctx, 3, 3, 3, 3); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	var n int
	if err := c.db.QueryRow("SELECT count(*) FROM scheduler.task_attempts WHERE executor_id IS NULL AND lease_expires_at IS NULL").Scan(&n); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	a := api.PullIdentity{ExecutorID: "A", SessionID: "first"}
	b := api.PullIdentity{ExecutorID: "B", SessionID: "second"}
	req := api.PullRequest{MaxItems: 2}
	batch, err := c.Pull(ctx, a, req, "pull")
	if err != nil || len(batch.Items) != 2 || batch.Items[0].LeaseExpiresAt.IsZero() {
		t.Fatal(batch, err)
	}
	next, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Pull(ctx, b, req, "old"); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if err = c.RecoverReadyLeases(ctx); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	other, err := next.Pull(ctx, b, req, "pull")
	if err != nil || len(other.Items) != 1 {
		t.Fatal(other, err)
	}
	item := batch.Items[0]
	report := api.PushRequest{Reports: []api.PushReport{{ItemID: item.ItemID, LeaseID: item.LeaseID, State: api.PushSucceeded}}}
	for _, wrong := range []api.PullIdentity{b, {ExecutorID: "A", SessionID: "new"}} {
		result, err := next.Push(ctx, wrong, "wrong", report)
		if err != nil || len(result.Rejected) != 1 {
			t.Fatal(result, err)
		}
	}
	result, err := next.Push(ctx, a, "valid", report)
	if err != nil || len(result.Accepted) != 1 {
		t.Fatal(result, err)
	}
	batchSQL(t, next, `UPDATE scheduler.task_attempts SET lease_expires_at=now()-interval '1 minute' WHERE settled_at IS NULL;
 UPDATE scheduler.task_attempts SET reservation_refs=reservation_refs-'pull' WHERE executor_id='B'`)
	for range 2 {
		if err = next.RecoverReadyLeases(ctx); err != nil {
			t.Fatal(err)
		}
	}
	checkHolds(t, next.db, 1)
	if n, err := next.RefillReady(ctx, 2, 2, 2, 2); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	retry, err := next.Pull(ctx, b, req, "retry")
	if err != nil || len(retry.Items) != 1 || retry.Items[0].ItemID != batch.Items[1].ItemID || retry.Items[0].LeaseID == batch.Items[1].LeaseID {
		t.Fatal(retry, err)
	}
}

func TestPullSkipsExpiredReady(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	old := submit(t, site, "expired")
	live := submit(t, site, "live")
	if n, err := c.RefillReady(ctx, 2, 2, 2, 2); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	batchSQL(t, c, "UPDATE scheduler.tasks SET expires_at=now()-interval '1 second' WHERE work_key='expired'")
	id := api.PullIdentity{ExecutorID: "node", SessionID: "session"}
	req := api.PullRequest{MaxItems: 2}
	for range 2 {
		got, err := c.Pull(ctx, id, req, "mixed")
		if err != nil || len(got.Items) != 1 || got.Items[0].ItemID != live.TaskID || got.Items[0].LeaseExpiresAt.IsZero() {
			t.Fatal(got, err)
		}
	}
	if task, err := site.GetTask(ctx, old.TaskID); err != nil || task.Status != api.TaskExpired || task.ErrorCode != "TASK_EXPIRED" {
		t.Fatal(task, err)
	}
	checkHolds(t, c.db, 1)
	if got, err := c.Pull(ctx, id, req, "next"); err != nil || len(got.Items) != 0 {
		t.Fatal(got, err)
	}
}

func TestPullEmptyReplay(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	id := api.PullIdentity{ExecutorID: "node", SessionID: "s"}
	req := api.PullRequest{MaxItems: 1, WaitMS: 1}
	first, err := c.Pull(ctx, id, req, "empty")
	if err != nil || len(first.Items) != 0 || first.NextPollAfterMS == 0 {
		t.Fatal(first, err)
	}
	submit(t, site, "new")
	if n, err := c.RefillReady(ctx, 1, 1, 1, 1); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if got, err := c.Pull(ctx, id, req, "empty"); err != nil || len(got.Items) != 0 || got.NextPollAfterMS != first.NextPollAfterMS {
		t.Fatal(got, err)
	}
	if _, err := c.Pull(ctx, id, api.PullRequest{MaxItems: 2}, "empty"); !errors.Is(err, scheduler.ErrPullIdempotencyReuse) {
		t.Fatal(err)
	}
	if got, err := c.Pull(ctx, id, req, "new"); err != nil || len(got.Items) != 1 {
		t.Fatal(got, err)
	}
}

func TestLeaseExpiryAtAttemptLimit(t *testing.T) {
	c, site := fixture(t)
	c.policy.MaxAttempts = 1
	ctx := t.Context()
	ref := submit(t, site, "limit")
	reserveOne(t, c)
	batchSQL(t, c, "UPDATE scheduler.task_attempts SET lease_expires_at=now()-interval '1 second'")
	for range 2 {
		if err := c.RecoverReadyLeases(ctx); err != nil {
			t.Fatal(err)
		}
	}
	checkHolds(t, c.db, 0)
	if task, err := site.GetTask(ctx, ref.TaskID); err != nil || task.Status != api.TaskFailed || task.ErrorCode != "LEASE_EXPIRED" {
		t.Fatal(task, err)
	}
	verifyEvents(t, site, "task_submitted", "task_ready", "task_failed")
	if n, err := c.RefillReady(ctx, 1, 1, 1, 1); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if got, err := c.Pull(ctx, api.PullIdentity{ExecutorID: "other", SessionID: "s"}, api.PullRequest{MaxItems: 1}, "retry"); err != nil || len(got.Items) != 0 {
		t.Fatal(got, err)
	}
}

func TestPullAllExpired(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	submit(t, site, "expired-only")
	if n, err := c.RefillReady(ctx, 1, 1, 1, 1); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	batchSQL(t, c, "UPDATE scheduler.tasks SET expires_at=now()-interval '1 second'")
	id := api.PullIdentity{ExecutorID: "node", SessionID: "session"}
	req := api.PullRequest{MaxItems: 1}
	if got, err := c.Pull(ctx, id, req, "expired"); err != nil || len(got.Items) != 0 || got.NextPollAfterMS == 0 {
		t.Fatal(got, err)
	}
	checkHolds(t, c.db, 0)
	verifyEvents(t, site, "task_submitted", "task_ready", "task_expired")
	submit(t, site, "next")
	if n, err := c.RefillReady(ctx, 1, 1, 1, 1); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if got, err := c.Pull(ctx, id, req, "expired"); err != nil || len(got.Items) != 0 {
		t.Fatal(got, err)
	}
	if got, err := c.Pull(ctx, id, req, "new"); err != nil || len(got.Items) != 1 {
		t.Fatal(got, err)
	}
}
