package handler

import (
	"context"
	"encoding/json"
	"testing"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
)

func TestRegistryRoutesAllTaskTypes(t *testing.T) {
	calls := make(map[api.TaskType]int)
	operation := func(taskType api.TaskType) func(context.Context, ProjectMetadataPayload) (executor.Result, error) {
		return func(context.Context, ProjectMetadataPayload) (executor.Result, error) {
			calls[taskType]++
			return executor.Result{ResultRef: string(taskType)}, nil
		}
	}
	registry := Registry(Operations{Metadata: operation(api.ProjectMetadata)})
	for _, taskType := range []api.TaskType{api.ProjectMetadata, api.ProjectArchive, api.CommentsPage, api.AssetRepair} {
		if _, ok := registry[taskType]; !ok {
			t.Fatalf("missing handler for %s", taskType)
		}
	}
	run, err := registry[api.ProjectMetadata].Execute(t.Context(), api.Dispatch{
		DispatchID: "d", TaskID: "t", AttemptID: "a", LeaseID: "l",
		TaskType: string(api.ProjectMetadata), Payload: json.RawMessage(`{"project_id":1}`),
	})
	if err != nil || run.ResultRef != string(api.ProjectMetadata) || calls[api.ProjectMetadata] != 1 {
		t.Fatalf("metadata handler = %+v, calls=%d, err=%v", run, calls[api.ProjectMetadata], err)
	}
}

func TestHandlersValidatePayloadAndRejectTrailingJSON(t *testing.T) {
	registry := Registry(Operations{Metadata: func(context.Context, ProjectMetadataPayload) (executor.Result, error) {
		return executor.Result{}, nil
	}})
	h := registry[api.ProjectMetadata]
	for _, payload := range []string{`{"project_id":0}`, `{"project_id":1}{}`, `{"project_id":1,"extra":true}`} {
		if _, err := h.Execute(t.Context(), api.Dispatch{TaskType: string(api.ProjectMetadata), Payload: json.RawMessage(payload)}); err == nil {
			t.Fatalf("accepted invalid payload %s", payload)
		}
	}
}

func TestMissingOperationIsExplicit(t *testing.T) {
	h := Registry(Operations{})[api.AssetRepair]
	_, err := h.Execute(t.Context(), api.Dispatch{
		TaskType: string(api.AssetRepair),
		Payload:  json.RawMessage(`{"project_id":1,"asset_key":"a"}`),
	})
	if err != ErrOperationUnavailable {
		t.Fatalf("missing operation error = %v", err)
	}
}
