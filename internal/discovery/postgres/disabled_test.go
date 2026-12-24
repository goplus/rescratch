package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

type missingDefaults struct{}

func (missingDefaults) Defaults(context.Context, d.TaskType, d.ExecutionMode) (d.UsageDefault, error) {
	return d.UsageDefault{
		Version:     "missing.v1",
		TaskType:    d.TaskMetadata,
		BaseObjects: 1,
	}, nil
}

func TestMissingDefaultsDoesNotClaim(t *testing.T) {
	store, _, e := setup(t, 1000)
	e.Defaults = missingDefaults{}
	_, err := e.Step(t.Context(), clock)
	var missing *d.MissingUsageError
	if !errors.As(err, &missing) {
		t.Fatal(err)
	}
	var count, next int
	if err = store.DB.QueryRow(`SELECT (SELECT count(*) FROM discovery.submissions),next_id FROM discovery.scan_ranges`).Scan(&count, &next); err != nil || count != 0 || next != 1000 {
		t.Fatal(count, next, err)
	}
}

func TestDisabledAfterLostQueueRetryStillReconciles(t *testing.T) {
	store, core, e := setup(t, 1000)
	core.feedback = d.QueueFull
	steps(t, e, clock)
	core.feedback = d.Accepted
	core.lose = true
	if _, err := e.Step(t.Context(), clock.Add(time.Minute)); err == nil {
		t.Fatal("expected lost ack")
	}
	e.Settings.Enabled = false
	steps(t, e, clock.Add(2*time.Minute))
	pending, err := store.Waiting(t.Context())
	if err != nil || pending != nil {
		t.Fatalf("lost queue retry not reconciled while disabled: %v %v", pending, err)
	}
}

func TestMissingAcknowledgementEventsDoNotStarveBoundTasks(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	cursor, err := store.Cursor(t.Context(), e.Subscription)
	if err != nil {
		t.Fatal(err)
	}
	page := d.EventPage{}
	for i := range 100 {
		page.Events = append(page.Events, d.InboxEvent{
			ID:         d.EventID(string(rune(1000 + i))),
			TaskID:     "unbound",
			TaskStatus: d.TaskFailed,
			Facts: d.EventFacts{
				Version:    1,
				OccurredAt: clock,
			},
		})
	}
	if err = store.Receive(t.Context(), cursor, page, clock); err != nil {
		t.Fatal(err)
	}
	complete(core, "index:v1:1-1:1", []d.MetadataResult{saved(1, clock)})
	steps(t, e, clock.Add(time.Second*2))
	var count int
	if err = store.DB.QueryRow(`SELECT count(*) FROM discovery.targets`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("unbound events starved bound task: %d %v", count, err)
	}
}
