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
	h := ready(t, c)
	submit(t, site, "pull")
	if n, err := c.ReserveReadyBatch(t.Context(), ReserveOptions{Sessions: map[string]string{"node": h.SessionID}, Limit: 1}); err != nil || n != 1 {
		t.Fatalf("reserve ready = %d %v", n, err)
	}
	identity := api.PullIdentity{ExecutorID: "node", SessionID: h.SessionID}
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

func TestPullRejectsExecutorDifferentFromReservation(t *testing.T) {
	c, site := fixture(t)
	h := ready(t, c)
	submit(t, site, "pull-owner")
	if n, err := c.ReserveReadyBatch(t.Context(), ReserveOptions{Sessions: map[string]string{"node": h.SessionID}, Limit: 1}); err != nil || n != 1 {
		t.Fatalf("reserve ready = %d %v", n, err)
	}
	if _, err := c.Pull(t.Context(), api.PullIdentity{ExecutorID: "other", SessionID: "other-session"}, api.PullRequest{MaxItems: 1}, "wrong-owner"); err == nil {
		t.Fatal("different executor received reserved task")
	}
	if depth := c.ReadyQueue().Depth(); depth != 1 {
		t.Fatalf("ready depth after owner rejection = %d", depth)
	}
}

func TestPullTransactionFailureReturnsItems(t *testing.T) {
	c, site := fixture(t)
	h := ready(t, c)
	submit(t, site, "pull-return")
	if n, err := c.ReserveReadyBatch(t.Context(), ReserveOptions{Sessions: map[string]string{"node": h.SessionID}, Limit: 1}); err != nil || n != 1 {
		t.Fatalf("reserve ready = %d %v", n, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Pull(ctx, api.PullIdentity{ExecutorID: "node", SessionID: h.SessionID}, api.PullRequest{MaxItems: 1}, "cancelled-pull"); err == nil {
		t.Fatal("cancelled pull succeeded")
	}
	if depth := c.ReadyQueue().Depth(); depth != 1 {
		t.Fatalf("ready depth after rollback = %d", depth)
	}
}

func TestRecoverReadyLeasesQueuesExpiredTask(t *testing.T) {
	c, site := fixture(t)
	h := ready(t, c)
	submit(t, site, "expired-pull")
	if n, err := c.ReserveReadyBatch(t.Context(), ReserveOptions{Sessions: map[string]string{"node": h.SessionID}, Limit: 1}); err != nil || n != 1 {
		t.Fatalf("reserve ready = %d %v", n, err)
	}
	identity := api.PullIdentity{ExecutorID: "node", SessionID: h.SessionID}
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
