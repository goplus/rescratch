package executor

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

type operation func(context.Context, api.Dispatch, Progress) (Result, error)

func (op operation) Type() api.TaskType { return api.ProjectMetadata }

func (op operation) Execute(ctx context.Context, d api.Dispatch, p Progress) (Result, error) {
	return op(ctx, d, p)
}

func newRuntime(store Store, op operation) *Runtime {
	return &Runtime{
		Store:    store,
		Handlers: map[api.TaskType]Handler{api.ProjectMetadata: op},
	}
}

func withCheckpoint() api.Dispatch {
	d := validDispatch()
	d.Checkpoint = json.RawMessage(`{"cursor":10}`)
	d.CheckpointVersion = 5
	return d
}

func TestCheckpointBaseline(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version int64
		data    string
		valid   bool
	}{
		{"版本倒退", 4, `{"cursor":1}`, false},
		{"同版本改内容", 5, `{"cursor":1}`, false},
		{"同版本同内容", 5, `{ "cursor" : 10.0 }`, true},
		{"版本推进", 6, `{"cursor":11}`, true},
		{"空断点", 6, "", false},
		{"空值", 6, " null ", false},
		{"无版本", 0, `{}`, false},
		{"负版本", -1, `{}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRuntime(NewMemoryStore(), func(ctx context.Context, d api.Dispatch, p Progress) (Result, error) {
				if p.Previous.CheckpointVersion != 5 || string(p.Previous.Checkpoint) != string(d.Checkpoint) {
					t.Fatal("未透传派发携带的初始断点")
				}
				out := Result{Checkpoint: json.RawMessage(tc.data), CheckpointVersion: tc.version}
				if err := p.Save(out); (err == nil) != tc.valid {
					t.Fatalf("阶段校验结果不符: %v", err)
				}
				return out, nil
			})
			got, err := r.Execute(t.Context(), withCheckpoint())
			if err != nil {
				t.Fatal(err)
			}
			if tc.valid {
				if got.State != RunSucceeded || got.CheckpointVersion != tc.version || string(got.Checkpoint) != tc.data {
					t.Fatal(got)
				}
			} else if got.State != RunFailed || got.ErrorCode != "INVALID_RESULT" || got.CheckpointVersion != 5 || string(got.Checkpoint) != `{"cursor":10}` {
				t.Fatalf("非法结果覆盖了原断点: %+v", got)
			}
			replay, err := r.Execute(t.Context(), withCheckpoint())
			if err != nil || !reflect.DeepEqual(replay, got) {
				t.Fatalf("重投结果不一致: %+v, %v", replay, err)
			}
		})
	}
}

func TestCheckpointJSONComparison(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		same bool
	}{
		{`{"a":[1,true],"b":null}`, `{"b":null,"a":[1.0,true]}`, true},
		{`[9007199254740992]`, `[9007199254740993]`, false},
		{`[1,2]`, `[2,1]`, false},
		{`{"a":null}`, `{"b":null}`, false},
		{`{}`, `[]`, false},
		{`[1]`, `[]`, false},
		{`1`, `"1"`, false},
	} {
		if sameCheckpoint([]byte(tc.a), []byte(tc.b)) != tc.same {
			t.Errorf("断点比较错误 %s / %s", tc.a, tc.b)
		}
	}
}

func TestProgressSurvivesInterruptedHandler(t *testing.T) {
	store := NewMemoryStore()
	d := withCheckpoint()
	d.LeaseExpiresAt = new(time.Now().Add(time.Minute))
	stage := Result{
		Facts:             json.RawMessage(`{"saved":12}`),
		Checkpoint:        json.RawMessage(`{"cursor":12}`),
		CheckpointVersion: 6,
		ActualUsage:       api.ResourceVector{api.HTTPRequests: 12},
		ActualDurationMS:  new(int64(80)),
	}
	// 模拟处理器在已确认一次阶段写入后中断，来不及返回最终结果。
	interrupted := errors.New("interrupted")
	var afterInterrupt func(Result) error
	first := newRuntime(store, func(ctx context.Context, _ api.Dispatch, p Progress) (Result, error) {
		afterInterrupt = p.Save
		if err := p.Save(stage); err != nil {
			t.Fatal(err)
		}
		panic(interrupted)
	})
	func() {
		defer func() {
			if recover() != interrupted {
				t.Fatal("未在预定阶段中断")
			}
		}()
		_, _ = first.Execute(t.Context(), d)
	}()
	if err := afterInterrupt(stage); !errors.Is(err, ErrStaleRun) {
		t.Fatalf("中断后仍可提交旧进度: %v", err)
	}
	saved, ok, err := store.Get(t.Context(), d.DispatchID)
	if err != nil || !ok || saved.State != RunRunning || saved.Sequence != 3 || !reflect.DeepEqual(saved.Result, stage) {
		t.Fatalf("中断后没有读到阶段记录: %+v %v", saved, err)
	}
	calls := 0
	var late func(Result) error
	restarted := newRuntime(store, func(ctx context.Context, input api.Dispatch, p Progress) (Result, error) {
		calls++
		if string(input.Checkpoint) != string(stage.Checkpoint) || input.CheckpointVersion != 6 || !reflect.DeepEqual(p.Previous, stage) {
			t.Fatal("未从最近一次有效进度恢复")
		}
		late = p.Save
		*p.Previous.ActualDurationMS = 1
		input.Checkpoint[0] = '!'
		for _, bad := range []Result{
			{ActualDurationMS: new(int64(79))},
			{ActualUsage: api.ResourceVector{api.HTTPRequests: 11}},
			{ActualUsage: api.ResourceVector{api.DownloadBytes: 0}},
			{Checkpoint: json.RawMessage(`{"cursor":13}`), CheckpointVersion: 6},
		} {
			if err := p.Save(bad); !errors.Is(err, ErrInvalidResult) {
				t.Fatalf("未拒绝进度回退: %v", err)
			}
		}
		return Result{ActualUsage: api.ResourceVector{api.HTTPRequests: 15}, ResultRef: "ref/1"}, nil
	})
	if run, err := restarted.Execute(t.Context(), d); !errors.Is(err, ErrReconcile) || run.State != RunRunning || calls != 0 {
		t.Fatal(run, err)
	}
	if _, err := restarted.Resume(t.Context(), d, saved.Sequence-1); !errors.Is(err, ErrStaleRun) || calls != 0 {
		t.Fatal(err)
	}
	got, err := restarted.Resume(t.Context(), d, saved.Sequence)
	if err != nil || got.State != RunSucceeded || calls != 1 || got.Sequence != 5 || got.Result.ActualUsage[api.HTTPRequests] != 15 ||
		got.Result.ActualDurationMS == nil || *got.Result.ActualDurationMS < 80 || string(got.Checkpoint) != string(stage.Checkpoint) || got.CheckpointVersion != 6 {
		t.Fatal(got, err)
	}
	if err := late(stage); !errors.Is(err, ErrStaleRun) {
		t.Fatal(err)
	}
}

func TestFailedReplayAndSanitization(t *testing.T) {
	calls := 0
	r := newRuntime(NewMemoryStore(), func(context.Context, api.Dispatch, Progress) (Result, error) {
		calls++
		return Result{ActualUsage: api.ResourceVector{api.HTTPRequests: 3}}, errors.New("private URL with token=do-not-save")
	})
	first, err := r.Execute(t.Context(), validDispatch())
	if err != nil || first.State != RunFailed || first.ErrorCode != "HANDLER_FAILED" || first.Error == "" || strings.Contains(first.Error, "token") {
		t.Fatal(first, err)
	}
	r.Handlers = nil
	second, err := r.Execute(t.Context(), validDispatch())
	if err != nil || calls != 1 || !reflect.DeepEqual(first, second) {
		t.Fatal(second, err, calls)
	}
}

func TestResultValidation(t *testing.T) {
	for _, out := range []Result{
		{ActualUsage: api.ResourceVector{"cpu": 1}},
		{ActualUsage: api.ResourceVector{api.HTTPRequests: -1}},
		{ActualDurationMS: new(int64(-1))},
		{Facts: json.RawMessage("{")},
		{Checkpoint: json.RawMessage("["), CheckpointVersion: 1},
		{CheckpointVersion: 1},
		{Checkpoint: json.RawMessage{}},
	} {
		r := newRuntime(NewMemoryStore(), func(context.Context, api.Dispatch, Progress) (Result, error) { return out, nil })
		run, err := r.Execute(t.Context(), validDispatch())
		if err != nil || run.State != RunFailed || run.ErrorCode != "INVALID_RESULT" || run.Result.Facts != nil || run.Result.ActualUsage != nil {
			t.Fatal(run, err)
		}
		if _, err := json.Marshal(run); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDurationPreservesZero(t *testing.T) {
	for _, explicit := range []bool{true, false} {
		now := time.Unix(1, 0)
		r := newRuntime(NewMemoryStore(), func(context.Context, api.Dispatch, Progress) (Result, error) {
			now = now.Add(50 * time.Millisecond)
			if explicit {
				return Result{ActualDurationMS: new(int64(0))}, nil
			}
			return Result{}, nil
		})
		r.Now = func() time.Time { return now }
		got, err := r.Execute(t.Context(), validDispatch())
		want := int64(50)
		if explicit {
			want = 0
		}
		if err != nil || got.Result.ActualDurationMS == nil || *got.Result.ActualDurationMS != want {
			t.Fatal(got, err)
		}
		data, err := json.Marshal(got.Result)
		if err != nil || explicit && !strings.Contains(string(data), `"actual_duration_ms":0`) {
			t.Fatal(string(data), err)
		}
	}
}
