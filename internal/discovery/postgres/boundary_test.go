package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

type expiredCore struct {
	*fakeCore      // 复用模拟任务及结果
	expired   bool // 是否已模拟过首次订阅过期
}

func (c *expiredCore) WatchEvents(ctx context.Context, cursor d.EventCursor) (d.EventPage, error) {
	if !c.expired {
		c.expired = true
		return d.EventPage{}, d.ErrCursorExpired
	}
	return d.EventPage{NextCursor: ptr(d.Cursor("fresh-start"))}, nil
}
func TestCursorExpirationReconcilesAcceptedTask(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	complete(core, "index:v1:1-1:1", []d.MetadataResult{saved(1, clock)})
	e.Core = &expiredCore{fakeCore: core}
	steps(t, e, clock.Add(2*time.Second))
	var count int
	if err := store.DB.QueryRow(`SELECT count(*) FROM discovery.targets`).Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	cursor, err := store.Cursor(t.Context(), e.Subscription)
	if err != nil || cursor.NextCursor == nil || *cursor.NextCursor != "fresh-start" {
		t.Fatal(cursor, err)
	}
}

func TestClaimRejectsMismatchedPersistedInput(t *testing.T) {
	store, core, e := setup(t, 10)
	candidate, err := store.SelectCandidate(t.Context(), 10, clock)
	if err != nil {
		t.Fatal(err)
	}
	defaults, _ := core.Defaults(t.Context(), d.TaskMetadata, d.ExecutionFetch)
	estimate, err := d.EstimateScan(d.ScanInput{
		Objects:   10,
		AsOf:      clock,
		ColdStart: .2,
		Mode:      d.ExecutionFetch,
	}, defaults)
	if err != nil {
		t.Fatal(err)
	}
	spec := d.TaskSpec{
		Submitter: "scratch",
		WorkKey:   candidate.Key(),
		TaskType:  d.TaskMetadata,
		Group:     d.GroupDiscovery,
		Payload: d.MetadataPayload{Range: &d.IDRange{
			Low:  2,
			High: 10,
		}},
		ExpectedValue:  estimate.Value,
		EstimatedUsage: estimate.Usage,
		EligibleAt:     clock,
	}
	if _, err = store.Claim(t.Context(), *candidate, spec, estimate.Snapshot); err == nil {
		t.Fatal("candidate and payload mismatch accepted")
	}
	steps(t, e, clock)
	if _, ok := core.tasks["index:v1:1-10:1"]; !ok {
		t.Fatal("invalid claim advanced cursor")
	}
}

func TestRepeatedTerminalWithNewEventIDs(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	complete(core, "index:v1:1-1:1", []d.MetadataResult{saved(1, clock)})
	steps(t, e, clock.Add(2*time.Second))
	event := core.events[0]
	event.ID = "000-first-by-sort"
	core.events = []d.InboxEvent{event}
	steps(t, e, clock.Add(3*time.Second))
	event.ID = "another-duplicate"
	core.events = []d.InboxEvent{event}
	steps(t, e, clock.Add(4*time.Second))
	var count, processed int
	if err := store.DB.QueryRow(`SELECT (SELECT count(*) FROM discovery.targets),(SELECT count(*) FROM discovery.inbox WHERE processed_at IS NOT NULL)`).Scan(&count, &processed); err != nil || count != 1 || processed != 3 {
		t.Fatal(count, processed, err)
	}
	if err := store.RecordFeedback(t.Context(), "index:v1:1-1:1", d.Feedback{
		Kind:    d.Accepted,
		WorkKey: "index:v1:1-1:1",
		Group:   d.GroupDiscovery,
		TaskID:  "different-task",
	}, clock); !errors.Is(err, d.ErrConflict) {
		t.Fatal(err)
	}
}

func TestIncompleteResultDoesNotBlockIndependentTask(t *testing.T) {
	store, core, e := setup(t, 2)
	e.Settings.BatchSize = 1
	steps(t, e, clock)
	steps(t, e, clock)
	complete(core, "index:v1:1-1:1", nil)
	complete(core, "index:v1:2-2:1", []d.MetadataResult{saved(2, clock)})
	if _, err := e.Step(t.Context(), clock.Add(2*time.Second)); err == nil {
		t.Fatal("incomplete result was not reported")
	}
	pending, err := store.Events(t.Context(), 10, nil)
	if err != nil || len(pending) != 1 || pending[0].TaskID != "index:v1:1-1:1" {
		t.Fatal(pending, err)
	}
	core.items["index:v1:1-1:1"] = []d.MetadataResult{saved(1, clock)}
	steps(t, e, clock.Add(3*time.Second))
	var count int
	if err := store.DB.QueryRow("SELECT count(*) FROM discovery.targets").Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
}
