package handler

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/discovery/coreclient"
	"github.com/goplus/rescratch/internal/executor"
)

const (
	version = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	asset   = "0123456789abcdef0123456789abcdef.svg"
)

// 只替代调度器的提交端，保留发现侧实际生成的任务类型和参数字节。
type captureSite struct {
	api.ConfiguredSite
	spec api.TaskSpec
}

func (s *captureSite) SubmitTask(_ context.Context, spec api.TaskSpec) (api.TaskRef, error) {
	s.spec = spec
	return api.TaskRef{TaskID: "task", WorkKey: spec.WorkKey}, nil
}

func TestRegistryRoutesAllTaskTypes(t *testing.T) {
	recovery := new(d.RecoveryRef("saved/7"))
	for _, tc := range []struct {
		name    string
		group   d.Group
		payload d.Payload
	}{
		{"首扫区间", d.GroupDiscovery, d.MetadataPayload{Range: &d.IDRange{Low: 1, High: d.MaxBatchSize}}},
		{"复访单个作品", d.GroupRefresh, d.MetadataPayload{ProjectIDs: []d.ProjectID{7}}},
		{"复扫列表", d.GroupRescan, d.MetadataPayload{ProjectIDs: []d.ProjectID{2, 7}, RecoveryRef: recovery}},
		{"按观察归档", d.GroupArchive, d.ArchivePayload{ProjectID: 7, VersionKey: "obs:observation/7"}},
		{"按版本补存", d.GroupArchive, d.ArchivePayload{ProjectID: 7, VersionKey: version, RecoveryRef: recovery}},
		{"评论首页", d.GroupComments, d.CommentsPayload{ProjectID: 7, Stream: d.RootComments, PageSize: 40}},
		{"评论续页", d.GroupComments, d.CommentsPayload{
			ProjectID: 7, Stream: d.RootComments, PageSize: 40, Cursor: new(d.Cursor("opaque:next==")),
			StopAtCommentID: new(d.CommentID(23)), RecoveryRef: recovery,
		}},
		{"作者头像", d.GroupRepair, d.AvatarPayload{ProjectID: 7, UserID: 22, Username: "creator"}},
		{"素材修复", d.GroupRepair, d.RepairPayload{ProjectID: 7, VersionKey: version, AssetMD5Ext: asset, RecoveryRef: recovery}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kind, _ := tc.group.TaskType()
			spec := d.TaskSpec{
				Submitter: "scratch", WorkKey: "work", Group: tc.group, TaskType: kind,
				Payload: tc.payload, EligibleAt: time.Now(), ExpectedValue: 1,
				EstimatedUsage: d.Usage{
					HTTPRequests: new(d.RequestCount(1)), DownloadBytes: new(d.ByteCount(2)),
					UploadBytes: new(d.ByteCount(3)), WorkerMS: new(d.Milliseconds(4)),
				},
			}
			if err := spec.Validate(); err != nil {
				t.Fatal(err)
			}
			site := &captureSite{}
			client := coreclient.Client{Site: site}
			feedback, err := client.SubmitTask(t.Context(), spec)
			if err != nil || feedback.Kind != d.Accepted {
				t.Fatalf("提交失败: %+v, %v", feedback, err)
			}
			dispatch := api.Dispatch{
				DispatchID: "dispatch", TaskID: string(feedback.TaskID), AttemptID: "attempt", LeaseID: "lease",
				TaskType: site.spec.TaskType, Payload: site.spec.Payload,
				Checkpoint: json.RawMessage(`{"item":1}`), CheckpointVersion: 5,
			}
			calls := 0
			check := func(got any, p executor.Progress) (executor.Result, error) {
				calls++
				want, _ := json.Marshal(tc.payload)
				raw, _ := json.Marshal(got)
				if !reflect.DeepEqual(raw, want) {
					t.Fatalf("操作入参变化: %+v，期望 %+v", string(raw), string(want))
				}
				if p.Previous.CheckpointVersion != 5 || string(p.Previous.Checkpoint) != `{"item":1}` {
					t.Fatalf("未传递原断点: %+v", p.Previous)
				}
				if err := p.Save(executor.Result{
					Checkpoint: json.RawMessage(`{"item":2}`), CheckpointVersion: 6,
					ActualUsage: api.ResourceVector{api.HTTPRequests: 2},
				}); err != nil {
					return executor.Result{}, err
				}
				return executor.Result{ResultRef: "results/7"}, nil
			}
			rt := executor.Runtime{Store: executor.NewMemoryStore(), Handlers: Registry(Operations{
				Metadata: func(_ context.Context, v ProjectMetadataPayload, p executor.Progress) (executor.Result, error) {
					return check(v, p)
				},
				Archive: func(_ context.Context, v ProjectArchivePayload, p executor.Progress) (executor.Result, error) {
					return check(v, p)
				},
				Comments: func(_ context.Context, v CommentsPagePayload, p executor.Progress) (executor.Result, error) {
					return check(v, p)
				},
				Collect: func(_ context.Context, v AssetCollectPayload, p executor.Progress) (executor.Result, error) {
					if v.Kind == "avatar" {
						return check(v.Avatar, p)
					}
					return check(v.Project, p)
				},
			})}
			for range 2 {
				run, err := rt.Execute(t.Context(), dispatch)
				if err != nil || calls != 1 || run.State != executor.RunSucceeded || run.Result.ResultRef != "results/7" ||
					run.CheckpointVersion != 6 || string(run.Checkpoint) != `{"item":2}` || run.Result.ActualUsage[api.HTTPRequests] != 2 {
					t.Fatalf("执行或重投结果异常: %+v，调用 %d 次，%v", run, calls, err)
				}
			}
		})
	}
}

func metadataDispatch() api.Dispatch {
	return api.Dispatch{
		DispatchID: "dispatch", TaskID: "task", AttemptID: "attempt", LeaseID: "lease",
		TaskType: string(api.ProjectMetadata), Payload: json.RawMessage(`{"ProjectIDs":[7]}`),
	}
}

func TestNewAttemptReceivesCheckpoint(t *testing.T) {
	dispatch := metadataDispatch()
	dispatch.Checkpoint = json.RawMessage(`{"part":3}`)
	dispatch.CheckpointVersion = 8
	h := Registry(Operations{Metadata: func(_ context.Context, _ ProjectMetadataPayload, p executor.Progress) (executor.Result, error) {
		if p.Previous.CheckpointVersion != 8 || string(p.Previous.Checkpoint) != `{"part":3}` || p.Previous.ActualUsage[api.HTTPRequests] != 1 {
			t.Fatalf("未保留恢复信息: %+v", p.Previous)
		}
		p.Previous.Checkpoint[0] = ' '
		return executor.Result{ResultRef: "results/7"}, nil
	}})[api.ProjectMetadata]
	progress := executor.Progress{Previous: executor.Result{ActualUsage: api.ResourceVector{api.HTTPRequests: 1}}}
	if _, err := h.Execute(t.Context(), dispatch, progress); err != nil || string(dispatch.Checkpoint) != `{"part":3}` {
		t.Fatalf("派发断点被修改: %s, %v", dispatch.Checkpoint, err)
	}
}

func TestMissingOperationIsExplicit(t *testing.T) {
	h := Registry(Operations{})[api.ProjectMetadata]
	if _, err := h.Execute(t.Context(), metadataDispatch(), executor.Progress{}); !errors.Is(err, ErrOperationUnavailable) {
		t.Fatalf("未注入操作时得到 %v", err)
	}
}

func TestMissingResultRefPreservesProgress(t *testing.T) {
	operationErr := errors.New("operation failed")
	for _, tc := range []struct {
		name string
		ref  string
		err  error
		want error
		code string
	}{
		{"空引用", "", nil, ErrMissingResultRef, "INVALID_RESULT"},
		{"空白引用", " \t", nil, ErrMissingResultRef, "INVALID_RESULT"},
		{"保留操作错误", "", operationErr, operationErr, "HANDLER_FAILED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			handlers := Registry(Operations{Metadata: func(context.Context, ProjectMetadataPayload, executor.Progress) (executor.Result, error) {
				calls++
				return executor.Result{
					ResultRef: tc.ref, Facts: json.RawMessage(`{"items":1}`), Checkpoint: json.RawMessage(`{"item":1}`),
					CheckpointVersion: 1, ActualUsage: api.ResourceVector{api.HTTPRequests: 3}, ActualDurationMS: new(int64(15)),
				}, tc.err
			}})
			dispatch := metadataDispatch()
			got, err := handlers[api.ProjectMetadata].Execute(t.Context(), dispatch, executor.Progress{})
			if !errors.Is(err, tc.want) || got.ResultRef != "" || got.ActualUsage[api.HTTPRequests] != 3 || got.CheckpointVersion != 1 {
				t.Fatalf("处理器结果异常: %+v, %v", got, err)
			}
			rt := executor.Runtime{Store: executor.NewMemoryStore(), Handlers: handlers}
			for range 2 {
				run, err := rt.Execute(t.Context(), dispatch)
				if err != nil || run.State != executor.RunFailed || run.ErrorCode != tc.code || calls != 2 || !reflect.DeepEqual(run.Result, got) {
					t.Fatalf("未保留失败结果或重复执行: %+v, %v", run, err)
				}
			}
		})
	}
}

func TestExpiredOrCancelledDispatchSkipsOperation(t *testing.T) {
	h := Registry(Operations{Metadata: func(context.Context, ProjectMetadataPayload, executor.Progress) (executor.Result, error) {
		t.Fatal("不应启动已过期或已取消的操作")
		return executor.Result{}, nil
	}})[api.ProjectMetadata]
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	dispatch := metadataDispatch()
	if _, err := h.Execute(ctx, dispatch, executor.Progress{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	dispatch.Deadline = new(time.Now().Add(-time.Second))
	if _, err := h.Execute(t.Context(), dispatch, executor.Progress{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestOperationHonorsEarliestDeadline(t *testing.T) {
	for _, first := range []string{"任务", "租约", "父上下文"} {
		t.Run(first, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				early, late := time.Now().Add(time.Second), time.Now().Add(time.Minute)
				ctx := t.Context()
				dispatch := metadataDispatch()
				dispatch.Deadline, dispatch.LeaseExpiresAt = &late, &late
				switch first {
				case "任务":
					dispatch.Deadline = &early
				case "租约":
					dispatch.LeaseExpiresAt = &early
				case "父上下文":
					var cancel context.CancelFunc
					ctx, cancel = context.WithDeadline(ctx, early)
					defer cancel()
				}
				h := Registry(Operations{Metadata: func(ctx context.Context, _ ProjectMetadataPayload, _ executor.Progress) (executor.Result, error) {
					if got, ok := ctx.Deadline(); !ok || !got.Equal(early) {
						t.Fatalf("最早截止时间应为 %v，实际为 %v", early, got)
					}
					<-ctx.Done()
					return executor.Result{ResultRef: "late"}, nil
				}})[api.ProjectMetadata]
				if _, err := h.Execute(ctx, dispatch, executor.Progress{}); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("到期后仍返回成功: %v", err)
				}
			})
		})
	}
}
