package postgres_test

import (
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestHistoryUsesLastFiveOriginalBatchesAndActualUsage(t *testing.T) {
	store, core, e := setup(t, 21)
	e.Settings.BatchSize = 1
	for i := 0; i < 20; i++ {
		now := clock.Add(time.Duration(i+2) * time.Second)
		steps(t, e, now)
		for key, spec := range core.tasks {
			if core.items[d.TaskID(key)] != nil {
				continue
			}
			id := spec.Payload.(d.MetadataPayload).Range.Low
			item := saved(id, now)
			if id > 6 {
				item = d.MetadataResult{
					ProjectID:  id,
					Outcome:    d.OutcomeInaccessible,
					ObservedAt: &now,
				}
			}
			complete(core, key, []d.MetadataResult{item})
			event := &core.events[len(core.events)-1]
			event.Facts.OccurredAt = now
			event.Facts.ActualUsage = &d.Usage{
				HTTPRequests:  ptr(d.RequestCount(1)),
				DownloadBytes: ptr(d.ByteCount(12)),
				UploadBytes:   ptr(d.ByteCount(7)),
				WorkerMS:      ptr(d.Milliseconds(0)),
			}
			event.Facts.ActualDurationMS = ptr(d.Milliseconds(500))
		}
	}
	e.Settings.Enabled = false
	steps(t, e, clock.Add(time.Minute))
	candidate, err := store.SelectCandidate(t.Context(), 1, clock.Add(2*time.Minute))
	if err != nil || candidate == nil {
		t.Fatal(candidate, err)
	}
	input, err := store.EstimateInput(t.Context(), *candidate, clock.Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if input.Accessible != 5 || input.Inaccessible != 0 || len(input.BatchKeys) != 5 || len(input.Samples) != 20 {
		t.Fatalf("history %+v", input)
	}
	input.Concurrency = 2
	estimate, err := d.EstimateScan(input, d.UsageDefault{})
	if err != nil {
		t.Fatal(err)
	}
	if estimate.Value != 1 || *estimate.Usage.DownloadBytes != 12 || *estimate.Usage.UploadBytes != 7 || *estimate.Usage.WorkerMS != 0 || estimate.DurationMS == nil || *estimate.DurationMS != 500 {
		t.Fatalf("actual feedback estimate %+v", estimate)
	}
	conflict := core.events[len(core.events)-1]
	conflict.ID = "pending-conflict"
	conflict.Facts.ActualUsage = nil
	cursor, err := store.Cursor(t.Context(), e.Subscription)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Receive(t.Context(), cursor, d.EventPage{Events: []d.InboxEvent{conflict}}, clock.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	input, err = store.EstimateInput(t.Context(), *candidate, clock.Add(2*time.Minute))
	if err != nil || input.Accessible != 4 || input.Inaccessible != 1 || len(input.BatchKeys) != 5 || len(input.Samples) != 19 {
		t.Fatalf("conflict displaced a valid batch: %d/%d %v %v", input.Accessible, input.Inaccessible, input.BatchKeys, err)
	}
}

func TestNonterminalEventAdvancesCursorWithoutApplying(t *testing.T) {
	store, _, _ := setup(t, 1)
	cursor, err := store.Cursor(t.Context(), "test")
	if err != nil {
		t.Fatal(err)
	}
	page := d.EventPage{
		NextCursor: ptr(d.Cursor("after-running")),
		Events: []d.InboxEvent{{
			ID:         "running",
			TaskID:     "task",
			TaskStatus: "running",
		}},
	}
	if err = store.Receive(t.Context(), cursor, page, clock); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = store.DB.QueryRow(`SELECT count(*) FROM discovery.inbox`).Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}
