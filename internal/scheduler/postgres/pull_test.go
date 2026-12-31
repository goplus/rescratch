package postgres

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

func TestPullConcurrentBatches(t *testing.T) {
	c, s := handoffCore(t)
	ctx := t.Context()
	var items []api.BatchSubmitTask
	for i := range 64 {
		items = append(items, projectItem(fmt.Sprint(i), i+1))
	}
	submitProjects(t, s.(api.BatchSite), "scratch-discovery", "prefix", items...)
	var wg sync.WaitGroup
	results := make(chan api.PullResponse, 16)
	for i := range 16 {
		wg.Go(func() {
			who := api.PullIdentity{ExecutorID: fmt.Sprint(i), SessionID: "s"}
			p, e := c.Pull(ctx, who, api.PullRequest{MaxItems: 8}, "batch")
			if e != nil {
				t.Error(e)
				return
			}
			results <- p
		})
	}
	wg.Wait()
	close(results)
	seen := map[string]bool{}
	for p := range results {
		if len(p.Items) > 8 {
			t.Fatal(len(p.Items))
		}
		for _, v := range p.Items {
			if seen[v.ItemID] || seen[v.LeaseID] || v.ItemID == "" || v.LeaseID == "" || v.ProjectID == 0 || v.LeaseExpiresAt.IsZero() {
				t.Fatal(v)
			}
			seen[v.ItemID], seen[v.LeaseID] = true, true
		}
	}
	if len(seen) != 128 {
		t.Fatal(len(seen))
	}
}

func TestPullWaitAndReplay(t *testing.T) {
	c, s := handoffCore(t)
	ctx := t.Context()
	who := api.PullIdentity{ExecutorID: "e", SessionID: "s"}
	empty := api.PullRequest{MaxItems: 1, WaitMS: 20}
	if p, e := c.Pull(ctx, who, empty, "empty"); e != nil || len(p.Items) != 0 || p.NextPollAfterMS == 0 {
		t.Fatal(p, e)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, e := c.Pull(cancelled, who, empty, "cancel"); e == nil {
		t.Fatal("expected cancellation")
	}
	c.db.SetMaxOpenConns(1)
	done := make(chan api.PullResponse, 1)
	go func() {
		p, e := c.Pull(ctx, who, api.PullRequest{MaxItems: 2, WaitMS: 2000}, "wait")
		if e != nil {
			t.Error(e)
		}
		done <- p
	}()
	time.Sleep(30 * time.Millisecond)
	if _, e := s.SubmitTask(ctx, handoffSpec("wake")); e != nil {
		t.Fatal(e)
	}
	if p := <-done; len(p.Items) != 1 || p.Items[0].ProjectID != 42 {
		t.Fatal(p)
	}
	future := projectItem("future", 43)
	future.EligibleAt = time.Now().Add(100 * time.Millisecond)
	submitProjects(t, s.(api.BatchSite), "scratch-discovery", "prefix", future)
	if p, e := c.Pull(ctx, who, api.PullRequest{MaxItems: 1, WaitMS: 2000}, "future"); e != nil || len(p.Items) != 1 || p.Items[0].ProjectID != 43 {
		t.Fatal(p, e)
	}
	submitProjects(t, s.(api.BatchSite), "scratch-discovery", "prefix", projectItem("more", 44))
	if p, e := c.Pull(ctx, who, empty, "empty"); e != nil || len(p.Items) != 0 {
		t.Fatal(p, e)
	}
}

func TestPullOrderAndSkipLocked(t *testing.T) {
	c, s := handoffCore(t)
	ctx := t.Context()
	who := api.PullIdentity{ExecutorID: "e", SessionID: "s"}
	var items []api.BatchSubmitTask
	for i := range 4 {
		v := projectItem(fmt.Sprint(i), i+1)
		v.EligibleAt = time.Now().Add(-time.Duration(i+1) * time.Hour)
		items = append(items, v)
	}
	r := submitProjects(t, s.(api.BatchSite), "scratch-discovery", "prefix", items...)
	tx, e := c.db.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer tx.Rollback()
	if _, e = tx.ExecContext(ctx, "SELECT id FROM scheduler.tasks WHERE id=$1 FOR UPDATE", r.Items[3].TaskID); e != nil {
		t.Fatal(e)
	}
	p, e := c.Pull(ctx, who, api.PullRequest{MaxItems: 2}, "ordered")
	if e != nil || len(p.Items) != 2 || p.QueueDepth != 2 || p.Items[0].ProjectID != 3 || p.Items[1].ProjectID != 2 {
		t.Fatal(p, e)
	}
}
