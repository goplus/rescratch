package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestBadPageDoesNotBlockNextPageOrSubmission(t *testing.T) {
	store, core, e := setup(t, 3)
	e.Settings.BatchSize = 1
	steps(t, e, clock)
	steps(t, e, clock.Add(time.Second))
	complete(core, "index:v1:3-3:1", nil)
	for i := range 100 {
		event := core.events[0]
		event.ID = d.EventID(fmt.Sprintf("bad-%03d", i))
		core.events = append(core.events, event)
	}
	complete(core, "index:v1:2-2:1", []d.MetadataResult{saved(2, clock)})
	if _, err := e.Step(t.Context(), clock.Add(2*time.Second)); err == nil {
		t.Fatal("missing error")
	}
	var targets, pending int
	if err := store.DB.QueryRow("SELECT (SELECT count(*) FROM discovery.targets),(SELECT count(*) FROM discovery.inbox WHERE processed_at IS NULL)").Scan(&targets, &pending); err != nil || targets != 1 || pending != 101 || len(core.tasks) != 3 {
		t.Fatal(targets, pending, len(core.tasks), err)
	}
}

type brokenLookup struct{ *fakeCore }

var errLookup = errors.New("lookup failed")

func (c brokenLookup) GetTask(ctx context.Context, id d.TaskID) (d.TaskSnapshot, error) {
	if id == "index:v1:2-2:1" {
		return d.TaskSnapshot{}, errLookup
	}
	return c.fakeCore.GetTask(ctx, id)
}

func TestLookupFailureDoesNotBlockOtherSnapshots(t *testing.T) {
	store, core, e := setup(t, 2)
	e.Settings.BatchSize = 1
	steps(t, e, clock)
	steps(t, e, clock.Add(time.Second))
	complete(core, "index:v1:1-1:1", []d.MetadataResult{saved(1, clock)})
	e.Core = brokenLookup{core}
	if err := e.Reconcile(t.Context(), clock.Add(2*time.Second)); !errors.Is(err, errLookup) {
		t.Fatal(err)
	}
	events, err := store.Events(t.Context(), 10, nil)
	if err != nil || len(events) != 1 || events[0].TaskID != "index:v1:1-1:1" {
		t.Fatal(events, err)
	}
}

func TestLateQueueFullCannotShortenCooldown(t *testing.T) {
	store, core, e := setup(t, 1)
	core.feedback = d.QueueFull
	steps(t, e, clock)
	key := d.WorkKey("index:v1:1-1:1")
	for _, delay := range []time.Duration{3 * time.Minute, 2 * time.Minute} {
		f := d.Feedback{
			Kind:    d.QueueFull,
			WorkKey: key,
			Group:   d.GroupDiscovery,
			RetryAt: ptr(clock.Add(delay)),
		}
		if err := store.RecordFeedback(t.Context(), key, f, clock); err != nil {
			t.Fatal(err)
		}
	}
	core.feedback = d.Accepted
	steps(t, e, clock.Add(2*time.Minute))
	if len(core.tasks) != 0 {
		t.Fatal("early retry")
	}
	steps(t, e, clock.Add(3*time.Minute))
	if len(core.tasks) != 1 {
		t.Fatal("retry missing")
	}
}

func TestUsageSummaryOutsideRecentBatches(t *testing.T) {
	store, core, e := setup(t, 8)
	e.Settings.BatchSize = 1
	for id := 8; id >= 2; id-- {
		steps(t, e, clock)
		complete(core, d.WorkKey(fmt.Sprintf("index:v1:%d-%d:1", id, id)), []d.MetadataResult{saved(d.ProjectID(id), clock)})
	}
	e.Settings.Enabled = false
	steps(t, e, clock.Add(2*time.Second))
	// 较早批次的明细无法解码时，用量统计仍只依赖回执汇总。
	if _, err := store.DB.Exec("UPDATE discovery.inbox SET facts=jsonb_set(facts,'{items,0,ReceiptRef}','{}') WHERE task_id='index:v1:8-8:1'"); err != nil {
		t.Fatal(err)
	}
	candidate, err := store.SelectCandidate(t.Context(), 1, clock.Add(time.Minute))
	if err != nil || candidate == nil {
		t.Fatal(err)
	}
	input, err := store.EstimateInput(t.Context(), *candidate, clock.Add(time.Minute))
	if err != nil || input.History.Tasks != 7 || input.Accessible != 5 {
		t.Fatal(input.History, input.Accessible, err)
	}
}

type blockedArchive struct {
	d.Repository
	started chan struct{}
}

func (s blockedArchive) WaitingGroup(ctx context.Context, g d.Group) (*d.Submission, error) {
	switch g {
	case d.GroupArchive:
		close(s.started)
		<-ctx.Done()
		return nil, ctx.Err()
	case d.GroupDiscovery:
		select {
		case <-s.started:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.Repository.WaitingGroup(ctx, g)
}

func TestContinuousSubmissionIsolatesBlockedGroup(t *testing.T) {
	store, _, e := setup(t, 3)
	e.Settings.BatchSize = 1
	e.Store = blockedArchive{store, make(chan struct{})}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.RunSubmissions(ctx)
	}()
	defer func() { cancel(); <-done }()
	for {
		var accepted int
		if err := store.DB.QueryRowContext(ctx, "SELECT count(*) FROM discovery.submissions WHERE task_id IS NOT NULL").Scan(&accepted); err != nil {
			t.Fatal(err)
		}
		if accepted == 3 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("accepted %d tasks while archive was blocked", accepted)
		case <-time.After(20 * time.Millisecond):
		}
	}
	if _, err := e.ReceiveAndApply(ctx, clock); err != nil {
		t.Fatal(err)
	}
}
