package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	p "github.com/goplus/rescratch/internal/discovery/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func ptr[T any](v T) *T { return &v }

var clock = time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)

type fakeCore struct {
	mu       sync.Mutex                      // 保护并发提交时的模拟状态
	tasks    map[d.WorkKey]d.TaskSpec        // 按工作键保存首次受理的原单
	events   []d.InboxEvent                  // 模拟订阅返回的事件
	items    map[d.TaskID][]d.MetadataResult // 按任务 ID 提供的逐项结果
	feedback d.FeedbackKind                  // 下一次提交要模拟的受理结果
	lose     bool                            // 是否模拟一次受理响应丢失
}

func (f *fakeCore) SubmitTask(_ context.Context, s d.TaskSpec) (d.Feedback, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := d.Feedback{
		Kind:    d.Accepted,
		WorkKey: s.WorkKey,
		Group:   s.Group,
		TaskID:  d.TaskID(s.WorkKey),
	}
	if old, ok := f.tasks[s.WorkKey]; ok {
		if !reflect.DeepEqual(old, s) {
			return out, errors.New("changed original spec")
		}
		return out, nil
	}
	switch f.feedback {
	case d.QueueFull:
		out.Kind = d.QueueFull
		out.TaskID = ""
		out.RetryAt = ptr(clock.Add(time.Minute))
		return out, nil
	case d.Rejected:
		out.Kind = d.Rejected
		out.TaskID = ""
		out.Reason = "unauthorized"
		return out, nil
	}
	f.tasks[s.WorkKey] = s
	if f.lose {
		f.lose = false
		return d.Feedback{}, errors.New("lost acknowledgement")
	}
	return out, nil
}
func (f *fakeCore) GetTask(_ context.Context, id d.TaskID) (d.TaskSnapshot, error) {
	for _, e := range f.events {
		if e.TaskID == id {
			return d.TaskSnapshot{
				TaskID:   id,
				Terminal: &e,
			}, nil
		}
	}
	return d.TaskSnapshot{TaskID: id}, nil
}
func (f *fakeCore) WatchEvents(_ context.Context, _ d.EventCursor) (d.EventPage, error) {
	return d.EventPage{
		Events:     f.events,
		NextCursor: ptr(d.Cursor("opaque:1")),
	}, nil
}
func (f *fakeCore) ReadResult(_ context.Context, ref d.ResultRef, cursor *d.Cursor, limit int) (d.ResultPage, error) {
	return d.ResultPage{
		Version: 1,
		TaskID:  d.TaskID(ref),
		Items:   f.items[d.TaskID(ref)],
	}, nil
}
func (f *fakeCore) Defaults(_ context.Context, task d.TaskType, mode d.ExecutionMode) (d.UsageDefault, error) {
	return d.UsageDefault{
		Version:     "fixture.v1",
		TaskType:    d.TaskMetadata,
		BaseObjects: 1,
		Usage: d.Usage{
			DownloadBytes: ptr(d.ByteCount(4096)),
			UploadBytes:   ptr(d.ByteCount(3277)),
			WorkerMS:      ptr(d.Milliseconds(240)),
		},
	}, nil
}
func setup(t *testing.T, count int) (*p.Store, *fakeCore, d.Engine) {
	t.Helper()
	return setupRange(t, d.IDRange{Low: 1, High: d.ProjectID(count)})
}

func setupRange(t *testing.T, bounds d.IDRange) (*p.Store, *fakeCore, d.Engine) {
	t.Helper()
	db := testpostgres.New(t, "../../../migrations")
	store := &p.Store{
		DB:         db,
		RetryDelay: func(d.RetryRound) time.Duration { return 0 },
	}
	core := &fakeCore{
		tasks: map[d.WorkKey]d.TaskSpec{},
		items: map[d.TaskID][]d.MetadataResult{},
	}
	engine := d.Engine{
		Store:    store,
		Core:     core,
		Results:  core,
		Defaults: core,
		Settings: d.Settings{
			Enabled:     true,
			Bounds:      bounds,
			BatchSize:   1000,
			ColdStart:   .2,
			Track:       []d.TaskType{d.TaskMetadata},
			Concurrency: 2,
		},
		Subscription: "scratch",
	}
	if err := engine.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	return store, core, engine
}
func steps(t *testing.T, e d.Engine, now time.Time) {
	t.Helper()
	if _, err := e.Step(t.Context(), now); err != nil {
		t.Fatal(err)
	}
}
func saved(id d.ProjectID, now time.Time) d.MetadataResult {
	return d.MetadataResult{
		ProjectID: id,
		Snapshot: &d.Observation{
			ObservationID: int64(id),
			ObservedAt:    now,
		},
		Outcome:        d.OutcomeSaved,
		ObservedAt:     &now,
		ObservationRef: ptr(d.ObservationRef(fmt.Sprintf("obs-%d", id))),
		ReceiptRef:     ptr(d.ReceiptRef(fmt.Sprintf("receipt-%d", id))),
		IndexedNew:     ptr(true),
	}
}
func complete(core *fakeCore, key d.WorkKey, items []d.MetadataResult) {
	id := d.TaskID(key)
	core.items[id] = items
	core.events = append(core.events, d.InboxEvent{
		ID:         d.EventID("event-" + key),
		TaskID:     id,
		TaskStatus: d.TaskSucceeded,
		ResultRef:  ptr(d.ResultRef(id)),
		Facts: d.EventFacts{
			Version:     1,
			OccurredAt:  clock.Add(time.Second),
			ActualUsage: &d.Usage{HTTPRequests: ptr(d.RequestCount(len(items)))},
		},
	})
}

func TestRangeRestartExpansionAndTail(t *testing.T) {
	store, core, e := setup(t, 2001)
	for range 3 {
		steps(t, e, clock)
	}
	if len(core.tasks) != 3 {
		t.Fatalf("tasks %d", len(core.tasks))
	}
	for _, key := range []d.WorkKey{"index:v1:1002-2001:1", "index:v1:2-1001:1", "index:v1:1-1:1"} {
		if _, ok := core.tasks[key]; !ok {
			t.Fatalf("missing %s", key)
		}
	}
	if err := e.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	steps(t, e, clock)
	if len(core.tasks) != 3 {
		t.Fatal("restart rescanned")
	}
	e.Settings.Bounds.High = 2010
	if err := e.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	steps(t, e, clock)
	if _, ok := core.tasks["index:v1:2002-2010:1"]; !ok {
		t.Fatal("extension not allocated")
	}
	if err := store.RegisterRange(t.Context(), d.IDRange{
		Low:  2,
		High: 2010,
	}); err == nil {
		t.Fatal("lower bound shrink accepted")
	}
	if err := store.RegisterRange(t.Context(), d.IDRange{
		Low:  1,
		High: 2001,
	}); err == nil {
		t.Fatal("shrink accepted")
	}
}

func TestRangeExpandLowerMillion(t *testing.T) {
	store, core, e := setupRange(t, d.IDRange{Low: 1453069437, High: 1454069436})
	ctx := t.Context()
	// The old range is exhausted. Keep its identity and cursor across restarts.
	var oldID int64
	if err := store.DB.QueryRow("UPDATE discovery.scan_ranges SET next_id=low_id-1 RETURNING range_id").Scan(&oldID); err != nil {
		t.Fatal(err)
	}
	e.Settings.Bounds.Low -= 1_000_000
	e.Settings.BatchSize = 1_000_000
	for range 2 {
		if err := e.Start(ctx); err != nil {
			t.Fatal(err)
		}
		steps(t, e, clock)
	}
	if _, ok := core.tasks["index:v1:1452069437-1453069436:1"]; !ok || len(core.tasks) != 1 {
		t.Fatalf("unexpected submissions: %v", core.tasks)
	}
	var count, unchanged int
	if err := store.DB.QueryRow(`SELECT count(*),count(*) FILTER (WHERE range_id=$1 AND low_id=1453069437 AND high_id=1454069436 AND next_id=1453069436) FROM discovery.scan_ranges`, oldID).Scan(&count, &unchanged); err != nil || count != 2 || unchanged != 1 {
		t.Fatal(count, unchanged, err)
	}
}

func TestRangeExpandBothKeepsPartialCursor(t *testing.T) {
	store, core, e := setupRange(t, d.IDRange{Low: 11, High: 1013})
	steps(t, e, clock)
	e.Settings.Bounds = d.IDRange{Low: 1, High: 1014}
	if err := e.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, key := range []d.WorkKey{"index:v1:1014-1014:1", "index:v1:11-13:1", "index:v1:1-10:1"} {
		steps(t, e, clock)
		if _, ok := core.tasks[key]; !ok {
			t.Fatalf("missing %s", key)
		}
	}
	if err := store.RegisterRange(t.Context(), d.IDRange{Low: 2, High: 1015}); err == nil {
		t.Fatal("shift accepted")
	}
}

func TestQueueFullAndLostAcknowledgement(t *testing.T) {
	store, core, e := setup(t, 2000)
	core.feedback = d.QueueFull
	steps(t, e, clock)
	sub, err := store.Waiting(t.Context())
	if err != nil || sub == nil {
		t.Fatal(sub, err)
	}
	original := sub.Spec
	steps(t, e, clock.Add(30*time.Second))
	if len(core.tasks) != 0 {
		t.Fatal("submitted before retry time")
	}
	core.feedback = d.Accepted
	core.lose = true
	if _, err = e.Step(t.Context(), clock.Add(time.Minute)); err == nil {
		t.Fatal("expected lost ack")
	}
	if len(core.tasks) != 1 {
		t.Fatal("task not accepted before loss")
	}
	steps(t, e, clock.Add(2*time.Minute))
	sub, err = store.Waiting(t.Context())
	if err != nil || sub != nil {
		t.Fatal(sub, err)
	}
	if !reflect.DeepEqual(core.tasks[original.WorkKey], original) {
		t.Fatal("replay changed spec")
	}
	steps(t, e, clock.Add(3*time.Minute))
	if len(core.tasks) != 2 {
		t.Fatal("acceptance did not free group")
	}
}

func TestMixedBatchRecoveryAndDeduplicatedDiscovery(t *testing.T) {
	store, core, e := setup(t, 2000)
	steps(t, e, clock)
	key := d.WorkKey("index:v1:1001-2000:1")
	var items []d.MetadataResult
	for id := d.ProjectID(1001); id <= 2000; id++ {
		item := saved(id, clock)
		switch {
		case id < 1191:
		case id < 1201:
			item.Outcome = d.OutcomeSaveFailed
			item.ReceiptRef = nil
			item.IndexedNew = nil
			item.ErrorCode = ptr(d.ErrorCode("SAVE_FAILED"))
			item.RecoveryRef = ptr(d.RecoveryRef(*item.ObservationRef))
		case id < 1981:
			item = d.MetadataResult{
				ProjectID:  id,
				Outcome:    d.OutcomeInaccessible,
				ObservedAt: ptr(clock),
			}
		default:
			item = d.MetadataResult{
				ProjectID: id,
				Outcome:   d.OutcomeUnknown,
			}
		}
		items = append(items, item)
	}
	complete(core, key, items)
	steps(t, e, clock.Add(2*time.Second))
	var targets, inaccessible, unknown, saveFailed int
	err := store.DB.QueryRow(`SELECT (SELECT count(*) FROM discovery.targets),
 (SELECT coalesce(sum(upper(r)-lower(r)),0) FROM discovery.pending_ids,unnest(members) r WHERE reason='inaccessible'),
 (SELECT coalesce(sum(upper(r)-lower(r)),0) FROM discovery.pending_ids,unnest(members) r WHERE reason='unknown'),
 (SELECT coalesce(sum(upper(r)-lower(r)),0) FROM discovery.pending_ids,unnest(members) r WHERE reason='save_failed')`).Scan(&targets, &inaccessible, &unknown, &saveFailed)
	if err != nil || targets != 200 || inaccessible != 780 || unknown != 20 || saveFailed != 10 {
		t.Fatalf("split %d/%d/%d/%d: %v", targets, inaccessible, unknown, saveFailed, err)
	}
	next := d.Candidate{
		RangeID: 1,
		Bounds: &d.IDRange{
			Low:  1,
			High: 1000,
		},
		EligibleAt: clock,
	}
	input, err := store.EstimateInput(t.Context(), next, clock.Add(3*time.Second))
	if err != nil || input.Accessible != 200 || input.Inaccessible != 780 {
		t.Fatalf("estimate %+v, %v", input, err)
	}
	e.Settings.Enabled = false
	// 一张补查已经受理，停用后应用其结果，不再领取其他失败项。
	for retryKey, spec := range core.tasks {
		if retryKey == key {
			continue
		}
		p := spec.Payload.(d.MetadataPayload)
		var recovered []d.MetadataResult
		for _, id := range p.ProjectIDs {
			recovered = append(recovered, saved(id, clock))
		}
		complete(core, retryKey, recovered)
	}
	steps(t, e, clock.Add(4*time.Second))
	input, err = store.EstimateInput(t.Context(), next, clock.Add(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if input.Accessible < 200 || input.Accessible > 220 {
		t.Fatalf("duplicate discovered results %+v", input)
	}
	before := input.Accessible
	steps(t, e, clock.Add(6*time.Second))
	input, err = store.EstimateInput(t.Context(), next, clock.Add(7*time.Second))
	if err != nil || input.Accessible != before {
		t.Fatalf("duplicate event increased yield %+v %v", input, err)
	}
}

func TestConcurrentClaimEventBeforeAckAndCursorCAS(t *testing.T) {
	store, core, e := setup(t, 1000)
	core.lose = true
	if _, err := e.Step(t.Context(), clock); err == nil {
		t.Fatal("expected loss")
	}
	key := d.WorkKey("index:v1:1-1000:1")
	var items []d.MetadataResult
	for id := d.ProjectID(1); id <= 1000; id++ {
		items = append(items, saved(id, clock))
	}
	complete(core, key, items)
	steps(t, e, clock.Add(2*time.Second))
	var count int
	if err := store.DB.QueryRow(`SELECT count(*) FROM discovery.targets`).Scan(&count); err != nil || count != 0 {
		t.Fatal("event applied before bind", count, err)
	}
	steps(t, e, clock.Add(3*time.Second))
	if err := store.DB.QueryRow(`SELECT count(*) FROM discovery.targets`).Scan(&count); err != nil || count != 1000 {
		t.Fatal(count, err)
	}
	c, err := store.Cursor(t.Context(), "scratch")
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Receive(t.Context(), c, d.EventPage{NextCursor: ptr(d.Cursor("new"))}, clock); err != nil {
		t.Fatal(err)
	}
	event := core.events[0]
	event.ID = "stale-page"
	if err = store.Receive(t.Context(), c, d.EventPage{Events: []d.InboxEvent{event}}, clock); !errors.Is(err, d.ErrConflict) {
		t.Fatal(err)
	}
	if err = store.DB.QueryRow(`SELECT count(*) FROM discovery.inbox WHERE event_id='stale-page'`).Scan(&count); err != nil || count != 0 {
		t.Fatal("partial stale page", count, err)
	}
}

func TestRejectedRangeAndConcurrentClaims(t *testing.T) {
	store, core, e := setup(t, 1000)
	candidate, err := store.SelectCandidate(t.Context(), 1000, clock)
	if err != nil {
		t.Fatal(err)
	}
	defaults, _ := core.Defaults(t.Context(), d.TaskMetadata, d.ExecutionFetch)
	estimate, err := d.EstimateScan(d.ScanInput{
		Objects:   1000,
		AsOf:      clock,
		ColdStart: .2,
		Mode:      d.ExecutionFetch,
	}, defaults)
	if err != nil {
		t.Fatal(err)
	}
	spec := d.TaskSpec{
		Submitter:      "scratch",
		WorkKey:        candidate.Key(),
		TaskType:       d.TaskMetadata,
		Group:          d.GroupDiscovery,
		Payload:        d.MetadataPayload{Range: candidate.Bounds},
		ExpectedValue:  estimate.Value,
		EstimatedUsage: estimate.Usage,
		EligibleAt:     clock,
	}
	results := make(chan error, 2)
	for range 2 {
		go func() { _, err := store.Claim(t.Context(), *candidate, spec, estimate.Snapshot); results <- err }()
	}
	a, b := <-results, <-results
	if !(a == nil && errors.Is(b, d.ErrStaleCandidate) || b == nil && errors.Is(a, d.ErrStaleCandidate)) {
		t.Fatal(a, b)
	}
	core.feedback = d.Rejected
	steps(t, e, clock)
	var reason string
	var due *time.Time
	if err = store.DB.QueryRow(`SELECT reason,next_check_at FROM discovery.pending_ids`).Scan(&reason, &due); err != nil || reason != "rejected" || due != nil {
		t.Fatal(reason, due, err)
	}
}

func TestPermanentFailuresKeepEvidenceWithoutRetry(t *testing.T) {
	store, core, e := setup(t, 3)
	steps(t, e, clock)
	later := clock.Add(time.Hour)
	complete(core, "index:v1:1-3:1", []d.MetadataResult{
		{ProjectID: 1, Outcome: d.OutcomeUnknown, ErrorCode: ptr(d.ErrorCode("INVALID_ARGUMENT")), RetryAt: &later},
		{ProjectID: 2, Outcome: d.OutcomeSaveFailed, ObservedAt: ptr(clock), ObservationRef: ptr(d.ObservationRef("obs")), ErrorCode: ptr(d.ErrorCode("PERMISSION_DENIED")), RetryAt: &later},
		{ProjectID: 3, Outcome: d.OutcomeUnknown, ErrorCode: ptr(d.ErrorCode("TIMEOUT")), RetryAt: &later},
	})
	e.Settings.Enabled = false
	steps(t, e, clock.Add(2*time.Second))
	var n int
	err := store.DB.QueryRow(`SELECT count(*) FROM discovery.pending_ids p JOIN discovery.submissions s ON s.work_key=p.last_failure_key JOIN discovery.inbox i USING(task_id)
 WHERE (p.members @> 1::bigint AND p.next_check_at IS NULL AND i.facts#>>'{items,0,ErrorCode}'='INVALID_ARGUMENT')
 OR (p.members @> 2::bigint AND p.next_check_at IS NULL AND i.facts#>>'{items,1,ErrorCode}'='PERMISSION_DENIED')
 OR (p.members @> 3::bigint AND p.next_check_at=$1)`, later).Scan(&n)
	if err != nil || n != 3 {
		t.Fatal(n, err)
	}
}
