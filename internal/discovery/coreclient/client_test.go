package coreclient

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	d "github.com/goplus/rescratch/internal/discovery"
)

type fakeSite struct {
	ref      schedulerapi.TaskRef
	last     schedulerapi.TaskSpec
	err      error
	page     schedulerapi.EventPage
	snapshot schedulerapi.TaskSnapshot
}

func (f *fakeSite) GetUsageDefaults(context.Context, string) (schedulerapi.UsageDefaults, error) {
	return schedulerapi.UsageDefaults{}, f.err
}
func (f *fakeSite) SubmitTask(_ context.Context, s schedulerapi.TaskSpec) (schedulerapi.TaskRef, error) {
	f.last = s
	return f.ref, f.err
}
func (f *fakeSite) GetTask(context.Context, string) (schedulerapi.TaskSnapshot, error) {
	return f.snapshot, f.err
}
func (f *fakeSite) WatchEvents(context.Context, schedulerapi.EventCursor) (schedulerapi.EventPage, error) {
	return f.page, f.err
}

func testSpec() d.TaskSpec {
	return d.TaskSpec{
		Submitter: "scratch", WorkKey: "index:v1:1-2:1", TaskType: d.TaskMetadata, Group: d.GroupDiscovery,
		Payload: d.MetadataPayload{Range: &d.IDRange{Low: 1, High: 2}}, ExpectedValue: 3,
		EstimatedUsage: d.Usage{HTTPRequests: ptr(d.RequestCount(2)), DownloadBytes: ptr(d.ByteCount(4)), UploadBytes: ptr(d.ByteCount(1)), WorkerMS: ptr(d.Milliseconds(8))},
		EligibleAt:     time.Unix(1, 0).UTC(),
	}
}

func ptr[T any](v T) *T { return &v }

func TestExecutorTaskTypeCompatibility(t *testing.T) {
	for submitted, expected := range map[d.TaskType]schedulerapi.TaskType{
		d.TaskMetadata: schedulerapi.ProjectMetadata,
		d.TaskArchive:  schedulerapi.ProjectArchive,
		d.TaskComments: schedulerapi.CommentsPage,
		d.TaskRepair:   schedulerapi.AssetCollect,
	} {
		if schedulerapi.TaskType(submitted) != expected || !expected.Valid() {
			t.Errorf("发现侧提交 %q，执行器约定为 %q", submitted, expected)
		}
	}
}

func TestSubmitTaskMapsContract(t *testing.T) {
	f := &fakeSite{ref: schedulerapi.TaskRef{TaskID: "task-1"}}
	c := Client{Site: f}
	got, err := c.SubmitTask(t.Context(), testSpec())
	if err != nil || got.Kind != d.Accepted || got.TaskID != "task-1" {
		t.Fatalf("feedback=%+v err=%v", got, err)
	}
	if f.last.TaskType != string(d.TaskMetadata) || f.last.Group != string(d.GroupDiscovery) || f.last.EstimatedUsage[schedulerapi.HTTPRequests] != 2 {
		t.Fatalf("task spec=%+v", f.last)
	}
	var payload d.MetadataPayload
	if err := json.Unmarshal(f.last.Payload, &payload); err != nil || payload.Range == nil || payload.Range.Low != 1 {
		t.Fatalf("payload=%s err=%v", f.last.Payload, err)
	}
}

func TestQueueFullMapsFeedback(t *testing.T) {
	retry := time.Unix(10, 0).UTC()
	f := &fakeSite{err: &schedulerapi.QueueFullError{Group: string(d.GroupDiscovery), RetryAt: retry}}
	got, err := (Client{Site: f}).SubmitTask(t.Context(), testSpec())
	if err != nil || got.Kind != d.QueueFull || got.RetryAt == nil || !got.RetryAt.Equal(retry) {
		t.Fatalf("feedback=%+v err=%v", got, err)
	}
}

func TestGetTaskMapsTerminal(t *testing.T) {
	when := time.Unix(20, 0).UTC()
	f := &fakeSite{snapshot: schedulerapi.TaskSnapshot{TaskID: "task-1", Status: schedulerapi.TaskSucceeded, OccurredAt: &when, TaskResult: schedulerapi.TaskResult{ResultRef: "result-1", ActualDurationMS: ptr(int64(9)), ActualUsage: schedulerapi.ResourceVector{schedulerapi.HTTPRequests: 4}}}}
	got, err := (Client{Site: f}).GetTask(t.Context(), "task-1")
	if err != nil || got.Terminal == nil || got.Terminal.ResultRef == nil || *got.Terminal.ResultRef != "result-1" || *got.Terminal.Facts.ActualDurationMS != 9 || *got.Terminal.Facts.ActualUsage.HTTPRequests != 4 {
		t.Fatalf("snapshot=%+v err=%v", got, err)
	}
}

func TestWatchEventsMapsAndSkipsNonTerminal(t *testing.T) {
	when := time.Unix(30, 0).UTC()
	f := &fakeSite{page: schedulerapi.EventPage{NextCursor: "next", Events: []schedulerapi.Event{{EventID: "ready", TaskID: "task-2", TaskStatus: schedulerapi.TaskReady}, {EventID: "running", TaskID: "task-1", TaskStatus: schedulerapi.TaskRunning}, {EventID: "done", TaskID: "task-1", TaskStatus: schedulerapi.TaskSucceeded, OccurredAt: when}}}}
	got, err := (Client{Site: f}).WatchEvents(t.Context(), d.EventCursor{SubscriptionID: "scratch", NextCursor: ptr(d.Cursor("old"))})
	if err != nil || len(got.Active) != 2 || got.Active[0] != "task-2" || got.Active[1] != "task-1" || len(got.Events) != 1 || got.Events[0].ID != "done" || got.NextCursor == nil || *got.NextCursor != "next" {
		t.Fatalf("page=%+v err=%v", got, err)
	}
}

func TestMissingSite(t *testing.T) {
	_, err := (Client{}).SubmitTask(t.Context(), testSpec())
	if !errors.Is(err, errors.New("missing scheduler site")) && err == nil {
		t.Fatal("expected missing site error")
	}
}

func TestUnknownStatusReachesEventValidation(t *testing.T) {
	f := &fakeSite{page: schedulerapi.EventPage{Events: []schedulerapi.Event{{EventID: "bad-status", TaskStatus: "unexpected"}}}}
	page, err := (Client{Site: f}).WatchEvents(t.Context(), d.EventCursor{})
	if err != nil || len(page.Events) != 1 || page.Events[0].ID != "bad-status" {
		t.Fatal(page, err)
	}
}

func TestSubmitRejectOnlyOnExplicitRefusal(t *testing.T) {
	f := &fakeSite{err: errors.Join(errors.New("submit"), &schedulerapi.PermanentRejectError{Code: "INVALID_TASK"})}
	c := Client{Site: f}
	spec := testSpec()
	got, err := c.SubmitTask(t.Context(), spec)
	if err != nil || got.Kind != d.Rejected || got.WorkKey != spec.WorkKey || got.Group != spec.Group || got.Reason != "INVALID_TASK" {
		t.Fatal(got, err)
	}
	f.err = context.DeadlineExceeded
	if got, err = c.SubmitTask(t.Context(), spec); !errors.Is(err, f.err) || got.Kind == d.Rejected {
		t.Fatal(got, err)
	}
}
