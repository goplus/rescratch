package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

func readyTestItem(id string) ReadyItem {
	return ReadyItem{ItemID: id, ProjectID: 10, TaskType: string(api.ProjectArchive), Payload: json.RawMessage(`{"id":10}`), LeaseID: "lease-" + id, LeaseExpiresAt: time.Now().Add(time.Minute)}
}

func TestReadyQueuePullFIFOAndIdempotent(t *testing.T) {
	q := NewReadyQueue()
	if err := q.Push(readyTestItem("a"), readyTestItem("b"), readyTestItem("c")); err != nil {
		t.Fatal(err)
	}
	identity := api.PullIdentity{ExecutorID: "executor-a", SessionID: "session-1"}
	want := api.PullRequest{MaxItems: 2}
	first, err := q.Pull(t.Context(), identity, want, "request-1")
	if err != nil || len(first.Items) != 2 || first.Items[0].ItemID != "a" || first.Items[1].ItemID != "b" {
		t.Fatalf("first pull = %#v, %v", first, err)
	}
	replay, err := q.Pull(t.Context(), identity, want, "request-1")
	if err != nil || len(replay.Items) != 2 || replay.Items[0].ItemID != "a" {
		t.Fatalf("replay = %#v, %v", replay, err)
	}
	if _, err = q.Pull(t.Context(), identity, api.PullRequest{MaxItems: 1}, "request-1"); !errors.Is(err, ErrPullIdempotencyReuse) {
		t.Fatalf("reuse error = %v", err)
	}
	if q.Depth() != 1 {
		t.Fatalf("depth = %d", q.Depth())
	}
}

func TestReadyQueuePullWaitAndCancel(t *testing.T) {
	q := NewReadyQueue()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := q.Pull(ctx, api.PullIdentity{ExecutorID: "e", SessionID: "s"}, api.PullRequest{MaxItems: 1, WaitMS: 100}, "cancelled"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel error = %v", err)
	}
	start := time.Now()
	response, err := q.Pull(t.Context(), api.PullIdentity{ExecutorID: "e", SessionID: "s"}, api.PullRequest{MaxItems: 1, WaitMS: 1}, "empty")
	if err != nil || len(response.Items) != 0 || time.Since(start) < time.Millisecond {
		t.Fatalf("empty pull = %#v, %v", response, err)
	}
}

func TestReadyQueueRejectsDuplicate(t *testing.T) {
	q := NewReadyQueue()
	item := readyTestItem("a")
	if err := q.Push(item); err != nil {
		t.Fatal(err)
	}
	if err := q.Push(item); !errors.Is(err, ErrReadyItemDuplicate) {
		t.Fatalf("duplicate error = %v", err)
	}
}

func TestReadyQueueValidationAndLifecycle(t *testing.T) {
	q := NewReadyQueue()
	bad := readyTestItem("bad")
	bad.Payload = json.RawMessage(`{"broken"`)
	if err := q.Push(bad); err == nil {
		t.Fatal("invalid payload accepted")
	}
	if err := q.Push(readyTestItem("a"), readyTestItem("a")); !errors.Is(err, ErrReadyItemDuplicate) {
		t.Fatalf("same batch duplicate = %v", err)
	}
	if err := q.Push(readyTestItem("a")); err != nil {
		t.Fatal(err)
	}
	identity := api.PullIdentity{ExecutorID: "e", SessionID: "s"}
	if _, err := q.Pull(t.Context(), identity, api.PullRequest{MaxItems: 1}, "key"); err != nil {
		t.Fatal(err)
	}
	if _, ok := q.Inflight("a"); !ok {
		t.Fatal("item not inflight")
	}
	q.Finish("a")
	if _, ok := q.Inflight("a"); ok {
		t.Fatal("finished item remains inflight")
	}
	if err := q.Push(readyTestItem("b")); err != nil {
		t.Fatal(err)
	}
	q.Reset()
	if q.Depth() != 0 {
		t.Fatalf("reset depth = %d", q.Depth())
	}
}

func TestReadyTimeoutReplay(t *testing.T) {
	q := NewReadyQueue()
	id := api.PullIdentity{ExecutorID: "node", SessionID: "session"}
	req := api.PullRequest{MaxItems: 1, WaitMS: 1}
	for range 2 {
		if got, err := q.Pull(t.Context(), id, req, "key"); err != nil || len(got.Items) != 0 || got.NextPollAfterMS == 0 {
			t.Fatal(got, err)
		}
		if q.Depth() == 0 {
			if err := q.Push(readyTestItem("a")); err != nil {
				t.Fatal(err)
			}
		}
	}
	req.MaxItems++
	if _, err := q.Pull(t.Context(), id, req, "key"); !errors.Is(err, ErrPullIdempotencyReuse) || q.Depth() != 1 {
		t.Fatal(err, q.Depth())
	}
}

func TestReadyQueueReturnCapacityAndForget(t *testing.T) {
	q := NewReadyQueue()
	items := []ReadyItem{readyTestItem("a"), readyTestItem("b")}
	if err := q.Push(items...); err != nil {
		t.Fatal(err)
	}
	identity := api.PullIdentity{ExecutorID: "executor", SessionID: "session"}
	pulled, err := q.PullItems(t.Context(), identity, api.PullRequest{MaxItems: 2}, "pull")
	if err != nil || len(pulled.Items) != 2 {
		t.Fatalf("pull items = %#v, %v", pulled, err)
	}
	if q.CapacityReached(1) || q.CapacityReached(3) || !q.CapacityReached(0) {
		t.Fatalf("unexpected capacity state depth=%d", q.Depth())
	}
	if err := q.Return(pulled.Items[:1]); err != nil {
		t.Fatal(err)
	}
	if got := q.Depth(); got != 1 {
		t.Fatalf("returned depth = %d", got)
	}
	if err := q.Return(pulled.Items[:1]); !errors.Is(err, ErrReadyItemDuplicate) {
		t.Fatalf("duplicate return = %v", err)
	}
	if err := q.ForgetPull(identity, "pull", pulled.Items[1:]); err != nil {
		t.Fatal(err)
	}
	if got := q.Depth(); got != 2 {
		t.Fatalf("forgotten depth = %d", got)
	}
	if _, ok := q.Inflight("a"); ok {
		t.Fatal("returned item remains inflight")
	}
}
