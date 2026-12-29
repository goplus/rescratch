package postgres_test

import (
	"context"
	"errors"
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
	cursor, err := s.Cursor(t.Context(), e.Subscription)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Receive(t.Context(), cursor, d.EventPage{CursorReset: true}, at); err != nil {
		t.Fatal(err)
	}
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

type unavailableFeed struct{ *fakeCore }

func (c unavailableFeed) WatchEvents(context.Context, d.EventCursor) (d.EventPage, error) {
	return d.EventPage{}, errLookup
}

func TestWatchFailureStillAppliesAndSubmits(t *testing.T) {
	s, core, e := setup(t, 2)
	e.Settings.BatchSize = 1
	steps(t, e, clock)
	complete(core, "index:v1:2-2:1", []d.MetadataResult{saved(2, clock)})
	if err := s.Recover(t.Context(), core.events[0], clock); err != nil {
		t.Fatal(err)
	}
	e.Core = unavailableFeed{core}
	progress, err := e.Step(t.Context(), clock.Add(time.Second))
	if !errors.Is(err, errLookup) || !progress || len(core.tasks) != 2 {
		t.Fatal(progress, err, len(core.tasks))
	}
	sub, err := s.SubmissionForTask(t.Context(), core.events[0].TaskID)
	if err != nil || sub.AppliedAt == nil {
		t.Fatal(sub, err)
	}
}

func TestGapSurvivesRestartAndConcurrentReset(t *testing.T) {
	s, core, e := setup(t, 1)
	ctx := t.Context()
	steps(t, e, clock)
	cursor := func() d.EventCursor {
		c, err := s.Cursor(ctx, e.Subscription)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	if cursor().RepairRevision != nil {
		t.Fatal("healthy subscription requested recovery")
	}
	if err := s.Receive(ctx, cursor(), d.EventPage{Events: []d.InboxEvent{{}}}, clock); !errors.Is(err, d.ErrInvalidEvent) {
		t.Fatal(err)
	}
	old := cursor()
	if old.RepairRevision == nil {
		t.Fatal("missing repair marker")
	}
	if err := s.Receive(ctx, old, d.EventPage{CursorReset: true}, clock); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishRepair(ctx, old); err != nil {
		t.Fatal(err)
	}
	if cursor().RepairRevision == nil {
		t.Fatal("lost newer gap")
	}
	complete(core, "index:v1:1-1:1", []d.MetadataResult{saved(1, clock)})
	core.events[0].ID = "scheduler:recovered"
	e.Core = hiddenFeed{core}
	steps(t, e, clock.Add(time.Second))
	sub, err := s.SubmissionForTask(ctx, core.events[0].TaskID)
	if err != nil || sub.AppliedAt == nil || cursor().RepairRevision != nil {
		t.Fatal(sub, err)
	}
}

type hiddenFeed struct{ *fakeCore }

func (c hiddenFeed) WatchEvents(context.Context, d.EventCursor) (d.EventPage, error) {
	return d.EventPage{}, nil
}

func TestCrossSourceReceiptReusesOnlyMatchingFacts(t *testing.T) {
	s, core, e := setup(t, 1)
	ctx := t.Context()
	steps(t, e, clock)
	complete(core, "index:v1:1-1:1", []d.MetadataResult{saved(1, clock)})
	steps(t, e, clock.Add(time.Second))
	copy := core.events[0]
	copy.ID = "scheduler:duplicate"
	if err := s.Recover(ctx, copy, clock.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := s.DB.QueryRow("SELECT count(processed_at) FROM discovery.inbox").Scan(&n); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	copy.ID = "scheduler:changed"
	copy.Facts.OccurredAt = clock.Add(time.Hour)
	if err := s.Recover(ctx, copy, clock.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	pending, err := s.Events(ctx, 10, nil)
	if err != nil || len(pending) != 1 || pending[0].ID != copy.ID {
		t.Fatal(pending, err)
	}
}

func TestIsolatedReceiptsStayOutOfReconciliation(t *testing.T) {
	s, core, e := setup(t, 2)
	e.Settings.BatchSize = 1
	steps(t, e, clock)
	steps(t, e, clock)
	complete(core, "index:v1:2-2:1", nil)
	complete(core, "index:v1:1-1:1", nil)
	ctx := t.Context()
	cursor, err := s.Cursor(ctx, e.Subscription)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Receive(ctx, cursor, d.EventPage{Events: core.events}, clock); err != nil {
		t.Fatal(err)
	}
	first, err := s.Events(ctx, 1, nil)
	if err != nil || len(first) != 1 || first[0].ID != core.events[0].ID {
		t.Fatal(first, err)
	}
	second, err := s.Events(ctx, 1, &first[0])
	if err != nil || len(second) != 1 || second[0].ID != core.events[1].ID {
		t.Fatal(second, err)
	}
	execCheck(t, s, "UPDATE discovery.inbox SET dead_lettered_at=now() WHERE event_id=$1", first[0].ID)
	execCheck(t, s, `UPDATE discovery.inbox SET facts=facts || '{"conflict":true}' WHERE event_id=$1`, second[0].ID)
	missing, err := s.MissingReceipts(ctx, clock, nil, 10)
	if err != nil || len(missing) != 0 {
		t.Fatal(missing, err)
	}
}

type countingResults struct {
	*fakeCore
	reads int
}

func (r *countingResults) ReadResult(ctx context.Context, ref d.ResultRef, cursor *d.Cursor, limit int) (d.ResultPage, error) {
	r.reads++
	return r.fakeCore.ReadResult(ctx, ref, cursor, limit)
}

func TestBothSourcesArriveBeforeApplication(t *testing.T) {
	s, core, e := setup(t, 1)
	steps(t, e, clock)
	complete(core, "index:v1:1-1:1", []d.MetadataResult{saved(1, clock)})
	snapshot := core.events[0]
	snapshot.ID = "scheduler:early"
	if err := s.Recover(t.Context(), snapshot, clock); err != nil {
		t.Fatal(err)
	}
	results := &countingResults{fakeCore: core}
	e.Results = results
	steps(t, e, clock.Add(time.Second))
	var n int
	if err := s.DB.QueryRow("SELECT count(processed_at) FROM discovery.inbox").Scan(&n); err != nil || n != 2 || results.reads != 1 {
		t.Fatal(n, results.reads, err)
	}
}
