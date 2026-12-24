package postgres_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestConflictStopsCursorNotIndependentWork(t *testing.T) {
	store, core, e := setup(t, 4)
	e.Settings.BatchSize = 1
	steps(t, e, clock)
	steps(t, e, clock)
	complete(core, "index:v1:4-4:1", []d.MetadataResult{saved(4, clock)})
	bad := core.events[0]
	bad.ResultRef = ptr(d.ResultRef("different"))
	core.events = append(core.events, bad)
	complete(core, "index:v1:3-3:1", []d.MetadataResult{saved(3, clock)})
	before, err := store.Cursor(t.Context(), e.Subscription)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		progress, err := e.Step(t.Context(), clock.Add(time.Duration(i+2)*time.Second))
		if !errors.Is(err, d.ErrEventConflict) || !progress || len(core.tasks) != 3+i {
			t.Fatalf("iteration %d: progress=%t tasks=%d err=%v", i, progress, len(core.tasks), err)
		}
		after, err := store.Cursor(t.Context(), e.Subscription)
		if err != nil || after.Revision != before.Revision || *after.NextCursor != *before.NextCursor {
			t.Fatalf("conflicting page advanced cursor: %+v %v", after, err)
		}
		var conflicts, processed, targets int
		err = store.DB.QueryRow(`SELECT count(*) FILTER (WHERE conflicting AND processed_at IS NULL AND result_ref='index:v1:4-4:1'),
 count(processed_at),(SELECT count(*) FROM discovery.targets WHERE project_id=3) FROM discovery.inbox`).Scan(&conflicts, &processed, &targets)
		if err != nil || conflicts != 1 || processed != 1 || targets != 1 {
			t.Fatal(conflicts, processed, targets, err)
		}
	}
}

func TestRepeatedTerminalComparesInstants(t *testing.T) {
	_, core, e := setup(t, 1)
	steps(t, e, clock)
	key := d.WorkKey("index:v1:1-1:1")
	item := saved(1, clock)
	item.SharedAt = ptr(clock.Add(-time.Hour))
	item.ModifiedAt = ptr(clock.Add(-time.Minute))
	item.RetryAt = ptr(clock.Add(time.Hour))
	complete(core, key, []d.MetadataResult{item})
	steps(t, e, clock.Add(2*time.Second))
	zone := time.FixedZone("local", 8*3600)
	item.SharedAt = ptr(item.SharedAt.In(zone))
	item.ModifiedAt = ptr(item.ModifiedAt.In(zone))
	item.Snapshot.ObservedAt = clock.In(zone)
	item.ObservedAt = ptr(clock.In(zone))
	item.RetryAt = ptr(item.RetryAt.In(zone))
	core.items[d.TaskID(key)][0] = item
	core.events[0].ID = "other-zone"
	steps(t, e, clock.Add(3*time.Second))
	core.events[0].ID = "later"
	core.items[d.TaskID(key)][0].RetryAt = ptr(item.RetryAt.Add(time.Nanosecond))
	if _, err := e.Step(t.Context(), clock.Add(4*time.Second)); !errors.Is(err, d.ErrConflict) {
		t.Fatalf("changed retry time accepted: %v", err)
	}
}

func TestMissingRecoveryItemFallsBackToFetch(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	item := saved(1, clock)
	item.Outcome = d.OutcomeSaveFailed
	item.ReceiptRef = nil
	item.IndexedNew = nil
	item.ErrorCode = ptr(d.ErrorCode("SAVE_FAILED"))
	complete(core, "index:v1:1-1:1", []d.MetadataResult{item})
	e.Settings.Enabled = false
	steps(t, e, clock.Add(2*time.Second))
	if _, err := store.DB.Exec(`UPDATE discovery.inbox SET facts=facts-'recovery_items'`); err != nil {
		t.Fatal(err)
	}
	e.Settings.Enabled = true
	steps(t, e, clock.Add(3*time.Second))
	if len(core.tasks) != 2 {
		t.Fatal("missing fetch retry")
	}
	for _, spec := range core.tasks {
		p := spec.Payload.(d.MetadataPayload)
		if p.Range == nil && (len(p.ProjectIDs) != 1 || p.ProjectIDs[0] != 1 || p.RecoveryRef != nil || *spec.EstimatedUsage.HTTPRequests != 1) {
			t.Fatalf("unexpected retry: %+v", spec)
		}
	}
}

func TestBatchTargetsRespectTrackingAndOutcome(t *testing.T) {
	store, core, e := setup(t, 5)
	e.Settings.Track = []d.TaskType{d.TaskMetadata, d.TaskArchive, d.TaskComments}
	steps(t, e, clock)
	e.Settings.Enabled = false
	unchanged := saved(2, clock)
	unchanged.Outcome = d.OutcomeUnchanged
	failed := saved(3, clock)
	failed.Outcome = d.OutcomeSaveFailed
	failed.ReceiptRef = nil
	failed.IndexedNew = nil
	failed.ErrorCode = ptr(d.ErrorCode("SAVE_FAILED"))
	failed.RecoveryRef = ptr(d.RecoveryRef("retry-3"))
	complete(core, "index:v1:1-5:1", []d.MetadataResult{saved(1, clock), unchanged, failed,
		{ProjectID: 4, Outcome: d.OutcomeInaccessible, ObservedAt: &clock},
		{ProjectID: 5, Outcome: d.OutcomeUnknown}})
	steps(t, e, clock.Add(2*time.Second))
	var total, downstream, blocked int
	err := store.DB.QueryRow(`SELECT count(*),count(*) FILTER (WHERE project_id IN (1,2) AND item_key IN ('roots','check') AND status='active'),
 count(*) FILTER (WHERE project_id=3 AND status='blocked' AND recovery_ref='retry-3' AND last_success_at IS NULL) FROM discovery.targets`).Scan(&total, &downstream, &blocked)
	if err != nil || total != 7 || downstream != 4 || blocked != 1 {
		t.Fatal(total, downstream, blocked, err)
	}
}

func TestInvalidEventDoesNotBlockPage(t *testing.T) {
	store, core, e := setup(t, 3)
	e.Settings.BatchSize = 1
	steps(t, e, clock)
	steps(t, e, clock)
	complete(core, "index:v1:3-3:1", []d.MetadataResult{saved(3, clock)})
	complete(core, "index:v1:2-2:1", []d.MetadataResult{saved(2, clock)})
	recovered := core.events[1]
	bad := recovered
	bad.ID = "bad-version"
	bad.Facts.Version = 2
	core.events = []d.InboxEvent{bad, core.events[0]}
	before, err := store.Cursor(t.Context(), e.Subscription)
	if err != nil {
		t.Fatal(err)
	}
	progress, err := e.Step(t.Context(), clock.Add(time.Second))
	if !progress || !errors.Is(err, d.ErrInvalidEvent) || !strings.Contains(err.Error(), "bad-version") || !strings.Contains(err.Error(), string(bad.TaskID)) || !strings.Contains(err.Error(), "version 2") || len(core.tasks) != 3 {
		t.Fatalf("progress=%t tasks=%d err=%v", progress, len(core.tasks), err)
	}
	after, err := store.Cursor(t.Context(), e.Subscription)
	if err != nil || after.Revision != before.Revision+1 {
		t.Fatal(after, err)
	}
	var received, processed int
	if err := store.DB.QueryRow("SELECT count(*),count(processed_at) FROM discovery.inbox").Scan(&received, &processed); err != nil || received != 1 || processed != 1 {
		t.Fatal(received, processed, err)
	}
	// GetTask 返回正确终态。下一页为空，确保只有补偿路径可以完成任务。
	core.events = []d.InboxEvent{recovered}
	if err := e.Reconcile(t.Context(), clock.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	core.events = nil
	steps(t, e, clock.Add(2*time.Second))
	if err := store.DB.QueryRow("SELECT count(*) FROM discovery.targets").Scan(&processed); err != nil || processed != 2 {
		t.Fatal(processed, err)
	}
}

func TestPendingPrefixAcrossRanges(t *testing.T) {
	store, _, e := setup(t, 1000000)
	steps(t, e, clock)
	_, err := store.DB.Exec(`INSERT INTO discovery.pending_ids(origin_key,last_failure_key,reason,members,next_check_at)
 SELECT work_key,work_key,'unknown','{[1,3),[8,1000001)}',$1 FROM discovery.submissions`, clock)
	if err != nil {
		t.Fatal(err)
	}
	c, err := store.SelectCandidate(t.Context(), 4, clock)
	if err != nil || c == nil || !slices.Equal(c.IDs, []d.ProjectID{1, 2, 8, 9}) {
		t.Fatal(c, err)
	}
}
