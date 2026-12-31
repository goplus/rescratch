package postgres

import (
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

func TestLeaseReplayAndLimit(t *testing.T) {
	c, s := handoffCore(t)
	ctx := t.Context()
	who := api.PullIdentity{ExecutorID: "executor", SessionID: "session"}
	item := projectItem("late", 42)
	item.EligibleAt = time.Now().Add(-48 * time.Hour)
	item.SubmittedAt = new(time.Now())
	r := submitProjects(t, s.(api.BatchSite), "scratch-refresh", "independent", item)
	if r.AcceptedCount != 1 {
		t.Fatal(r)
	}
	req := api.PullRequest{MaxItems: 1}
	pull := func(key string) api.PullResponse {
		p, e := c.Pull(ctx, who, req, key)
		if e != nil || len(p.Items) != 1 {
			t.Fatal(p, e)
		}
		return p
	}
	first := pull("one")
	restart := func() {
		fresh, e := NewCore(c.db, c.policy)
		if e != nil {
			t.Fatal(e)
		}
		if e = fresh.Takeover(ctx); e != nil {
			t.Fatal(e)
		}
		c = fresh
	}
	if got := pull("one"); !reflect.DeepEqual(got, first) {
		t.Fatal(got, first)
	}
	if _, e := c.Pull(ctx, who, api.PullRequest{MaxItems: 2}, "one"); !errors.Is(e, scheduler.ErrPullIdempotencyReuse) {
		t.Fatal(e)
	}
	restart()
	if got, e := c.Pull(ctx, who, req, "one"); e != nil || len(got.Items) != 0 {
		t.Fatal(got, e)
	}
	push := func(key string, p api.PullResponse) api.PushResponse {
		v := p.Items[0]
		res, e := c.Push(ctx, who, key, api.PushRequest{Reports: []api.PushReport{{ItemID: v.ItemID, LeaseID: v.LeaseID, State: api.PushRetryableFailed}}})
		if e != nil {
			t.Fatal(e)
		}
		return res
	}
	if _, e := c.db.ExecContext(ctx, "UPDATE scheduler.tasks SET lease_expires_at=now()-interval '1 second'"); e != nil {
		t.Fatal(e)
	}
	if out := push("expired", first); len(out.Rejected) != 1 || out.Rejected[0].Code != "LEASE_EXPIRED" {
		t.Fatal(out)
	}
	if e := c.RecoverLeases(ctx); e != nil {
		t.Fatal(e)
	}
	for _, k := range []string{"two", "three"} {
		p := pull(k)
		if k == "two" {
			if out := push("old-lease", first); len(out.Rejected) != 1 || out.Rejected[0].Code != "LEASE_MISMATCH" {
				t.Fatal(out)
			}
		}
		if out := push(k, p); len(out.Accepted) != 1 {
			t.Fatal(out)
		}
		if out := push(k+"-dup", p); len(out.Duplicate) != 1 {
			t.Fatal(out)
		}
	}
	if got, e := c.Pull(ctx, who, req, "four"); e != nil || len(got.Items) != 0 {
		t.Fatal(got, e)
	}
	v, e := s.GetTask(ctx, r.Items[0].TaskID)
	if e != nil || v.Status != api.TaskFailed || v.ErrorCode != "MAX_ATTEMPTS_EXCEEDED" || v.OccurredAt == nil {
		t.Fatal(v, e)
	}
	c.pruneRequests(time.Now().Add(11 * time.Minute))
	if len(c.pushIdem) != 0 || len(c.pullIdem) != 0 {
		t.Fatal("cache not reclaimed")
	}
	restart()
	if got, e := c.Pull(ctx, who, req, "one"); e != nil || len(got.Items) != 0 {
		t.Fatal(got, e)
	}
}

func TestWaitingExpiry(t *testing.T) {
	c, s := handoffCore(t)
	b := s.(api.BatchSite)
	ctx := t.Context()
	a, z := projectItem("a", 42), projectItem("z", 43)
	a.EligibleAt = time.Now().Add(-time.Hour)
	z.EligibleAt = a.EligibleAt
	submitProjects(t, b, "scratch-discovery", "prefix", a, z)
	if _, e := c.db.ExecContext(ctx, "UPDATE scheduler.tasks SET expires_at=now()-interval '1 minute'"); e != nil {
		t.Fatal(e)
	}
	if e := c.RecoverLeases(ctx); e != nil {
		t.Fatal(e)
	}
	page, e := b.PullResults(ctx, api.ResultsPullRequest{Limit: 10})
	if e != nil || len(page.Items) != 2 {
		t.Fatal(page, e)
	}
	for _, v := range page.Items {
		if v.Status != api.TaskExpired || v.OccurredAt == nil || v.ErrorCode != "TASK_EXPIRED" {
			t.Fatal(v)
		}
	}
}

func TestConcurrentTerminalPush(t *testing.T) {
	c, s := handoffCore(t)
	ctx := t.Context()
	ref, e := s.SubmitTask(ctx, handoffSpec("race"))
	if e != nil {
		t.Fatal(e)
	}
	who := api.PullIdentity{ExecutorID: "e", SessionID: "s"}
	p, e := c.Pull(ctx, who, api.PullRequest{MaxItems: 1}, "one")
	if e != nil || len(p.Items) != 1 {
		t.Fatal(p, e)
	}
	var wg sync.WaitGroup
	var replies [2]api.PushResponse
	for i, state := range []api.PushState{api.PushSucceeded, api.PushCancelled} {
		wg.Go(func() {
			out, err := c.Push(ctx, who, string(state), api.PushRequest{Reports: []api.PushReport{{ItemID: ref.TaskID, LeaseID: p.Items[0].LeaseID, State: state}}})
			if err != nil {
				t.Error(err)
			}
			replies[i] = out
		})
	}
	wg.Wait()
	if len(replies[0].Accepted)+len(replies[1].Accepted) != 1 || len(replies[0].Rejected)+len(replies[1].Rejected) != 1 {
		t.Fatal(replies)
	}
}
