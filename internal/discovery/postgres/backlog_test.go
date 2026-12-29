package postgres_test

import (
	"context"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestMissingReceiptsPageAndCursor(t *testing.T) {
	s, core, e := setup(t, 3)
	e.Settings.BatchSize = 1
	ctx := t.Context()
	for range 3 {
		steps(t, e, clock)
	}
	page := func(at time.Time, after *d.ReceiptKey) []d.ReceiptKey {
		t.Helper()
		keys, err := s.MissingReceipts(ctx, at, after, 1)
		if err != nil {
			t.Fatal(err)
		}
		return keys
	}
	if keys := page(clock.Add(-time.Second), nil); len(keys) != 0 {
		t.Fatal(keys)
	}
	cursor, err := s.Cursor(ctx, e.Subscription)
	if err != nil {
		t.Fatal(err)
	}
	var after *d.ReceiptKey
	for i := 0; i < 3; i++ {
		keys := page(clock, after)
		if len(keys) != 1 || after != nil && keys[0].WorkKey <= after.WorkKey {
			t.Fatal(keys, after)
		}
		after = &keys[0]
		complete(core, after.WorkKey, nil)
	}
	if keys := page(clock, after); len(keys) != 0 {
		t.Fatal(keys)
	}
	if err := e.Reconcile(ctx, clock); err != nil {
		t.Fatal(err)
	}
	if keys := page(clock, nil); len(keys) != 0 {
		t.Fatal(keys)
	}
	// 补查期间已发出的订阅请求仍可按原游标提交同一批事件。
	if err := s.Receive(ctx, cursor, d.EventPage{Events: core.events, NextCursor: ptr(d.Cursor("next"))}, clock); err != nil {
		t.Fatal(err)
	}
	events, err := s.Events(ctx, 10, nil)
	if err != nil || len(events) != 3 {
		t.Fatal(events, err)
	}
}

func TestPrefetchRechecksChangedSchedule(t *testing.T) {
	s, e, now := archiveChecks(t, 3)
	s.EnablePrefetch()
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) { return nil, nil }
	steps(t, e, now)
	execCheck(t, s, "UPDATE discovery.targets SET next_check_at=$1 WHERE project_id=2", now.Add(time.Hour))
	steps(t, e, now)
	steps(t, e, now)
	var n int
	if err := s.DB.QueryRow(`SELECT count(*) FROM discovery.submissions JOIN discovery.targets USING(target_id) WHERE project_id IN (1,3)`).Scan(&n); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	if err := s.DB.QueryRow(`SELECT count(*) FROM discovery.submissions JOIN discovery.targets USING(target_id) WHERE project_id=2`).Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

type blockedReconcile struct {
	*fakeCore
	started   chan struct{}
	delivered bool
}

func (c *blockedReconcile) GetTask(ctx context.Context, id d.TaskID) (d.TaskSnapshot, error) {
	close(c.started)
	<-ctx.Done()
	return d.TaskSnapshot{}, ctx.Err()
}

func (c *blockedReconcile) WatchEvents(ctx context.Context, cur d.EventCursor) (d.EventPage, error) {
	if !c.delivered {
		c.delivered = true
		select {
		case <-c.started:
			return c.fakeCore.WatchEvents(ctx, cur)
		case <-ctx.Done():
		}
	} else {
		<-ctx.Done()
	}
	return d.EventPage{}, ctx.Err()
}

func TestBlockedReconcileDoesNotBlockReceipts(t *testing.T) {
	s, core, e := setup(t, 1)
	at := time.Now().UTC().Add(-2 * time.Minute)
	steps(t, e, at)
	complete(core, "index:v1:1-1:1", []d.MetadataResult{saved(1, clock)})
	e.Core = &blockedReconcile{fakeCore: core, started: make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	stopped := make(chan struct{})
	go func() { defer close(stopped); e.RunReceipts(ctx) }()
	defer func() { cancel(); <-stopped }()
	for {
		var n int
		if err := s.DB.QueryRowContext(ctx, "SELECT count(*) FROM discovery.inbox WHERE processed_at IS NOT NULL").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 1 {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("blocked receipt")
		case <-time.After(25 * time.Millisecond):
		}
	}
}
