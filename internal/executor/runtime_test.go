package executor

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

type testHandler struct {
	taskType api.TaskType
	calls    int
}

func (h *testHandler) Type() api.TaskType { return h.taskType }

func (h *testHandler) Execute(context.Context, api.Dispatch, Progress) (Result, error) {
	h.calls++
	return Result{
		Facts:       json.RawMessage(`{"changed":true}`),
		ResultRef:   "result/1",
		ActualUsage: api.ResourceVector{api.HTTPRequests: 1},
	}, nil
}

func validDispatch() api.Dispatch {
	return api.Dispatch{
		DispatchID: "dispatch-1",
		TaskID:     "task-1",
		AttemptID:  "attempt-1",
		TaskType:   string(api.ProjectMetadata),
		Payload:    json.RawMessage(`{"project_id":1}`),
		LeaseID:    "lease-1",
	}
}

func TestRuntimeExecutesAndDeduplicatesDispatch(t *testing.T) {
	store := NewMemoryStore()
	handler := &testHandler{taskType: api.ProjectMetadata}
	runtime := Runtime{
		Store:    store,
		Handlers: map[api.TaskType]Handler{api.ProjectMetadata: handler},
		Now:      func() time.Time { return time.Unix(10, 0) },
	}
	first, err := runtime.Execute(t.Context(), validDispatch())
	if err != nil || first.State != RunSucceeded || handler.calls != 1 {
		t.Fatalf("first execution = %+v, calls=%d, err=%v", first, handler.calls, err)
	}
	second, err := runtime.Execute(t.Context(), validDispatch())
	if err != nil || second.DispatchID != first.DispatchID || handler.calls != 1 {
		t.Fatalf("duplicate execution = %+v, calls=%d, err=%v", second, handler.calls, err)
	}
	if string(second.Result.Facts) != `{"changed":true}` || second.Result.ResultRef != "result/1" {
		t.Fatalf("result was not persisted: %+v", second.Result)
	}
}

func TestRuntimeRejectsConflictingDispatchIdentity(t *testing.T) {
	store := NewMemoryStore()
	handler := &testHandler{taskType: api.ProjectMetadata}
	runtime := Runtime{Store: store, Handlers: map[api.TaskType]Handler{api.ProjectMetadata: handler}}
	if _, err := runtime.Execute(t.Context(), validDispatch()); err != nil {
		t.Fatal(err)
	}
	conflict := validDispatch()
	conflict.TaskID = "other-task"
	if _, err := runtime.Execute(t.Context(), conflict); !errors.Is(err, ErrDispatchConflict) {
		t.Fatalf("conflicting dispatch error = %v", err)
	}
}

func TestRuntimeRequiresHandlerAndValidDispatch(t *testing.T) {
	runtime := Runtime{Store: NewMemoryStore(), Handlers: map[api.TaskType]Handler{}}
	run, err := runtime.Execute(t.Context(), validDispatch())
	if !errors.Is(err, ErrHandlerMissing) || run.State != "" {
		t.Fatalf("missing handler = %+v, %v", run, err)
	}
	if _, found, err := runtime.Store.Get(t.Context(), validDispatch().DispatchID); err != nil || found {
		t.Fatalf("缺少处理器时不应占用派发编号: %v, %v", found, err)
	}
	runtime.Handlers[api.ProjectMetadata] = &testHandler{taskType: api.ProjectMetadata}
	if run, err = runtime.Execute(t.Context(), validDispatch()); err != nil || run.State != RunSucceeded {
		t.Fatalf("补齐处理器后重投失败: %+v, %v", run, err)
	}
	bad := validDispatch()
	bad.Payload = json.RawMessage(`{"project_id":`)
	if _, err := runtime.Execute(t.Context(), bad); !errors.Is(err, ErrInvalidDispatch) {
		t.Fatalf("invalid dispatch = %v", err)
	}
}
