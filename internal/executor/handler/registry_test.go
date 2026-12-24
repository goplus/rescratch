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
	operation := func(taskType api.TaskType) func(context.Context, ProjectMetadataPayload, executor.Progress) (executor.Result, error) {
		return func(context.Context, ProjectMetadataPayload, executor.Progress) (executor.Result, error) {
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
	}, executor.Progress{})
	if err != nil || run.ResultRef != string(api.ProjectMetadata) || calls[api.ProjectMetadata] != 1 {
		t.Fatalf("metadata handler = %+v, calls=%d, err=%v", run, calls[api.ProjectMetadata], err)
	}
}

func TestHandlersValidatePayloadAndRejectTrailingJSON(t *testing.T) {
	registry := Registry(Operations{Metadata: func(context.Context, ProjectMetadataPayload, executor.Progress) (executor.Result, error) {
		return executor.Result{}, nil
	}})
	h := registry[api.ProjectMetadata]
	for _, payload := range []string{`{"project_id":0}`, `{"project_id":1}{}`, `{"project_id":1,"extra":true}`} {
		if _, err := h.Execute(t.Context(), api.Dispatch{TaskType: string(api.ProjectMetadata), Payload: json.RawMessage(payload)}, executor.Progress{}); err == nil {
			t.Fatalf("accepted invalid payload %s", payload)
		}
	}
}

func TestMissingOperationIsExplicit(t *testing.T) {
	h := Registry(Operations{})[api.AssetRepair]
	_, err := h.Execute(t.Context(), api.Dispatch{
		TaskType: string(api.AssetRepair),
		Payload:  json.RawMessage(`{"project_id":1,"asset_key":"a"}`),
	}, executor.Progress{})
	if err != ErrOperationUnavailable {
		t.Fatalf("missing operation error = %v", err)
	}
}

func TestOperationsReceiveProgress(t *testing.T) {
	save := func(p executor.Progress) (executor.Result, error) {
		if p.Previous.CheckpointVersion != 1 {
			t.Fatal("没有把旧断点传给采集操作")
		}
		return executor.Result{}, p.Save(executor.Result{
			Checkpoint:        json.RawMessage(`{"cursor":2}`),
			CheckpointVersion: 2,
			ActualUsage:       api.ResourceVector{api.HTTPRequests: 2},
		})
	}
	r := executor.Runtime{
		Store: executor.NewMemoryStore(),
		Handlers: Registry(Operations{
			Metadata: func(_ context.Context, _ ProjectMetadataPayload, p executor.Progress) (executor.Result, error) {
				return save(p)
			},
			Archive: func(_ context.Context, _ ProjectArchivePayload, p executor.Progress) (executor.Result, error) {
				return save(p)
			},
			Comments: func(_ context.Context, _ CommentsPagePayload, p executor.Progress) (executor.Result, error) {
				return save(p)
			},
			Repair: func(_ context.Context, _ AssetRepairPayload, p executor.Progress) (executor.Result, error) {
				return save(p)
			},
		}),
	}
	for kind, payload := range map[api.TaskType]string{
		api.ProjectMetadata: `{"project_id":1}`,
		api.ProjectArchive:  `{"project_id":1,"version_id":"v1"}`,
		api.CommentsPage:    `{"project_id":1,"username":"u","page_size":10}`,
		api.AssetRepair:     `{"project_id":1,"asset_key":"asset"}`,
	} {
		run, err := r.Execute(t.Context(), api.Dispatch{
			DispatchID:        string(kind),
			TaskID:            "t",
			AttemptID:         "a",
			LeaseID:           "l",
			TaskType:          string(kind),
			Payload:           json.RawMessage(payload),
			Checkpoint:        json.RawMessage(`{"cursor":1}`),
			CheckpointVersion: 1,
		})
		if err != nil || run.State != executor.RunSucceeded || run.CheckpointVersion != 2 || run.Result.ActualUsage[api.HTTPRequests] != 2 {
			t.Fatalf("任务 %s 未保存阶段进度: %+v, %v", kind, run, err)
		}
	}
}
