package postgres_test

import (
	"errors"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestSaveRecoveryCountsDiscoveryOnce(t *testing.T) {
	store, core, e := setup(t, 200)
	steps(t, e, clock)
	key := d.WorkKey("index:v1:1-200:1")
	var items []d.MetadataResult
	for id := d.ProjectID(1); id <= 200; id++ {
		item := saved(id, clock)
		if id > 190 {
			item.Outcome = d.OutcomeSaveFailed
			item.ReceiptRef = nil
			item.IndexedNew = nil
			item.ErrorCode = ptr(d.ErrorCode("SAVE_FAILED"))
			item.RecoveryRef = ptr(d.RecoveryRef(*item.ObservationRef))
		}
		items = append(items, item)
	}
	complete(core, key, items)
	for round := 0; round < 11; round++ {
		steps(t, e, clock.Add(time.Duration(round+2)*time.Second))
		for retryKey, spec := range core.tasks {
			if retryKey == key || core.items[d.TaskID(retryKey)] != nil {
				continue
			}
			p := spec.Payload.(d.MetadataPayload)
			if len(p.ProjectIDs) != 1 || p.ProjectIDs[0] <= 190 || p.RecoveryRef == nil || *spec.EstimatedUsage.HTTPRequests != 0 || spec.ExpectedValue != 0 {
				t.Fatalf("bad save-only task %+v", spec)
			}
			e.Settings.Track = nil // 移除跟踪后仍须写回在途补存结果。
			complete(core, retryKey, []d.MetadataResult{saved(p.ProjectIDs[0], clock)})
		}
	}
	steps(t, e, clock.Add(20*time.Second))
	var pending, savedTargets int
	err := store.DB.QueryRow(`SELECT (SELECT count(*) FROM discovery.pending_ids),(SELECT count(*) FROM discovery.targets WHERE last_success_at IS NOT NULL)`).Scan(&pending, &savedTargets)
	if err != nil || pending != 0 || savedTargets != 200 || len(core.tasks) != 11 {
		t.Fatalf("save recovery pending=%d saved=%d tasks=%d err=%v", pending, savedTargets, len(core.tasks), err)
	}
	if err = e.Store.RegisterRange(t.Context(), d.IDRange{
		Low:  1,
		High: 201,
	}); err != nil {
		t.Fatal(err)
	}
	input, err := store.EstimateInput(t.Context(), d.Candidate{
		RangeID: 1,
		Bounds: &d.IDRange{
			Low:  1,
			High: 1,
		},
	}, clock.Add(time.Minute))
	// 同一范围原批已经确认过的 200 个 ID，补存不会增加分子。
	if err != nil {
		t.Fatal(err)
	}
	// 使用补查候选查询原范围全部已确认批次。
	input, err = store.EstimateInput(t.Context(), d.Candidate{
		IDs:       []d.ProjectID{191},
		OriginKey: key,
	}, clock.Add(time.Minute))
	if err != nil || input.Accessible != 200 {
		t.Fatalf("discovery counted twice: %+v %v", input, err)
	}
}

func TestUnknownRetriesExhaustWithoutLosingIDs(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	complete(core, "index:v1:1-1:1", []d.MetadataResult{{
		ProjectID: 1,
		Outcome:   d.OutcomeUnknown,
	}})
	for round := 0; round < 4; round++ {
		steps(t, e, clock.Add(time.Duration(round+2)*time.Second))
		for key := range core.tasks {
			if core.items[d.TaskID(key)] == nil {
				complete(core, key, []d.MetadataResult{{
					ProjectID: 1,
					Outcome:   d.OutcomeUnknown,
				}})
			}
		}
	}
	steps(t, e, clock.Add(time.Minute))
	var retry int
	var due *time.Time
	var members string
	if err := store.DB.QueryRow(`SELECT retry_round,next_check_at,members::text FROM discovery.pending_ids`).Scan(&retry, &due, &members); err != nil || retry != 3 || due != nil || members != "{[1,2)}" || len(core.tasks) != 4 {
		t.Fatalf("exhaustion: %d %v %s tasks=%d %v", retry, due, members, len(core.tasks), err)
	}
}

func TestInvalidResultAndEventConflictLeaveProgress(t *testing.T) {
	store, core, e := setup(t, 2)
	steps(t, e, clock)
	key := d.WorkKey("index:v1:1-2:1")
	complete(core, key, []d.MetadataResult{saved(1, clock)})
	if _, err := e.Step(t.Context(), clock.Add(2*time.Second)); err == nil {
		t.Fatal("missing item accepted")
	}
	var count int
	if err := store.DB.QueryRow(`SELECT count(*) FROM discovery.targets`).Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
	core.items[d.TaskID(key)] = []d.MetadataResult{saved(1, clock), saved(2, clock)}
	steps(t, e, clock.Add(3*time.Second))
	changed := core.events[0]
	changed.ID = "different-event"
	changed.Facts.ActualUsage = &d.Usage{HTTPRequests: ptr(d.RequestCount(100))}
	core.events = []d.InboxEvent{changed}
	if _, err := e.Step(t.Context(), clock.Add(4*time.Second)); !errors.Is(err, d.ErrConflict) {
		t.Fatalf("different terminal accepted: %v", err)
	}
	var requests int
	if err := store.DB.QueryRow(`SELECT (actual_usage->>'http_requests')::int FROM discovery.submissions`).Scan(&requests); err != nil || requests != 1 {
		t.Fatal("conflict overwrote usage", requests, err)
	}
}

func TestDuplicateEventIDConflictIsReported(t *testing.T) {
	_, core, e := setup(t, 1)
	steps(t, e, clock)
	complete(core, "index:v1:1-1:1", []d.MetadataResult{saved(1, clock)})
	steps(t, e, clock.Add(2*time.Second))
	core.events[0].ResultRef = ptr(d.ResultRef("different"))
	if _, err := e.Step(t.Context(), clock.Add(3*time.Second)); !errors.Is(err, d.ErrConflict) {
		t.Fatalf("same event ID conflict swallowed: %v", err)
	}
}

func TestExpiredReferenceRefetchesOnlyFailedID(t *testing.T) {
	_, core, e := setup(t, 2)
	steps(t, e, clock)
	failed := saved(2, clock)
	failed.Outcome = d.OutcomeSaveFailed
	failed.ReceiptRef = nil
	failed.IndexedNew = nil
	failed.ErrorCode = ptr(d.ErrorCode("SAVE_FAILED"))
	failed.RecoveryRef = ptr(d.RecoveryRef("expired"))
	complete(core, "index:v1:1-2:1", []d.MetadataResult{saved(1, clock), failed})
	steps(t, e, clock.Add(2*time.Second))
	retry := outstanding(t, core, d.GroupDiscovery)
	if retry.Payload.(d.MetadataPayload).RecoveryRef == nil {
		t.Fatal(retry)
	}
	complete(core, retry.WorkKey, []d.MetadataResult{{ProjectID: 2, Outcome: d.OutcomeUnknown, ErrorCode: ptr(d.ErrorCode("RECOVERY_UNAVAILABLE"))}})
	steps(t, e, clock.Add(4*time.Second))
	fetch := outstanding(t, core, d.GroupDiscovery)
	p := fetch.Payload.(d.MetadataPayload)
	if p.RecoveryRef != nil || len(p.ProjectIDs) != 1 || p.ProjectIDs[0] != 2 || *fetch.EstimatedUsage.HTTPRequests != 1 {
		t.Fatalf("expected fetch of 2, got %+v", p)
	}
	complete(core, fetch.WorkKey, []d.MetadataResult{saved(2, clock.Add(5*time.Second))})
	steps(t, e, clock.Add(6*time.Second))
}
