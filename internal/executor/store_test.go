package executor

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

func TestStoreIdentityAndIsolation(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	d := withCheckpoint()
	now := time.Now()
	d.Deadline = new(now.Add(time.Minute))
	d.LeaseExpiresAt = new(now.Add(30 * time.Second))
	first, reused, err := store.Begin(ctx, d, now)
	if err != nil || reused {
		t.Fatal(first, err)
	}
	first.Checkpoint[0] = '!'
	*first.LeaseExpiresAt = now
	*first.Deadline = now
	run, reused, err := store.Begin(ctx, d, now)
	if err != nil || !reused || !run.matches(d) || string(run.Checkpoint) != `{"cursor":10}` {
		t.Fatal(run, err)
	}
	for _, change := range []func(*api.Dispatch){
		func(v *api.Dispatch) { v.TaskID = "other" },
		func(v *api.Dispatch) { v.AttemptID = "other" },
		func(v *api.Dispatch) { v.LeaseID = "other" },
		func(v *api.Dispatch) { v.TaskType = string(api.AssetRepair) },
		func(v *api.Dispatch) { v.Payload = json.RawMessage(`{"project_id":2}`) },
		func(v *api.Dispatch) { v.Deadline = nil },
		func(v *api.Dispatch) { v.LeaseExpiresAt = new(now.Add(time.Hour)) },
	} {
		conflict := d
		change(&conflict)
		if _, _, err := store.Begin(ctx, conflict, now); !errors.Is(err, ErrDispatchConflict) {
			t.Fatal(err)
		}
	}
	run.State = RunRunning
	run.Sequence++
	if err := store.Update(ctx, run, 1); err != nil {
		t.Fatal(err)
	}
	next, err := run.advance(Result{
		Facts:             json.RawMessage(`{"items":3}`),
		ActualDurationMS:  new(int64(12)),
		ActualUsage:       api.ResourceVector{api.HTTPRequests: 2},
		Checkpoint:        json.RawMessage(`{"cursor":11}`),
		CheckpointVersion: 6,
	}, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Update(ctx, next, 2); err != nil {
		t.Fatal(err)
	}
	want := next.clone()
	mutate := func(v Run) {
		v.Result.Facts[0] = '!'
		v.Result.Checkpoint[0] = '!'
		v.Result.ActualUsage[api.HTTPRequests] = 99
		*v.Result.ActualDurationMS = 0
		v.Checkpoint[0] = '!'
		*v.Deadline = now
		*v.LeaseExpiresAt = now
	}
	mutate(next)
	snapshot, _, _ := store.Get(ctx, d.DispatchID)
	if !reflect.DeepEqual(snapshot, want) {
		t.Fatal("写入后仍共享数据")
	}
	mutate(snapshot)
	replay, _, err := store.Begin(ctx, d, now)
	if err != nil || !reflect.DeepEqual(replay, want) {
		t.Fatal("查询后仍共享数据", err)
	}
	mutate(replay)
	got, _, _ := store.Get(ctx, d.DispatchID)
	if !reflect.DeepEqual(got, want) {
		t.Fatal("重投后仍共享数据")
	}
}

func TestStoreTransitions(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	r, _, _ := store.Begin(ctx, validDispatch(), time.Now())
	next := r
	next.Sequence++
	next.State = RunSucceeded
	if err := store.Update(ctx, next, r.Sequence); !errors.Is(err, ErrStaleRun) {
		t.Fatal(err)
	}
	next.State = RunRunning
	for _, change := range []func(*Run){
		func(v *Run) { v.TaskType = api.AssetRepair },
		func(v *Run) { v.PayloadDigest[1]++ },
		func(v *Run) { v.LeaseID = "wrong" },
	} {
		conflict := next
		change(&conflict)
		if err := store.Update(ctx, conflict, r.Sequence); !errors.Is(err, ErrDispatchConflict) {
			t.Fatal(err)
		}
	}
	invalid := next
	invalid.Result.ActualUsage = api.ResourceVector{api.HTTPRequests: -1}
	if err := store.Update(ctx, invalid, r.Sequence); !errors.Is(err, ErrInvalidResult) {
		t.Fatal(err)
	}
	if err := store.Update(ctx, next, r.Sequence); err != nil {
		t.Fatal(err)
	}
	if err := store.Update(ctx, next, r.Sequence); !errors.Is(err, ErrStaleRun) {
		t.Fatal(err)
	}
	next.Sequence++
	next.State = RunSucceeded
	if err := store.Update(ctx, next, 2); err != nil {
		t.Fatal(err)
	}
	next.Sequence++
	next.State = RunRunning
	if err := store.Update(ctx, next, 3); !errors.Is(err, ErrStaleRun) {
		t.Fatal(err)
	}
}

func TestConcurrentRedelivery(t *testing.T) {
	ctx := t.Context()
	entered := make(chan struct{})
	release := make(chan struct{})
	r := newRuntime(NewMemoryStore(), func(context.Context, api.Dispatch, Progress) (Result, error) {
		close(entered)
		<-release
		return Result{}, nil
	})
	var wg sync.WaitGroup
	wg.Go(func() {
		run, err := r.Execute(ctx, validDispatch())
		if err != nil || run.State != RunSucceeded {
			t.Error(run, err)
		}
	})
	<-entered
	var duplicates sync.WaitGroup
	for range 16 {
		duplicates.Go(func() {
			run, err := r.Execute(ctx, validDispatch())
			if !errors.Is(err, ErrReconcile) || run.State != RunRunning {
				t.Error(run, err)
			}
		})
	}
	duplicates.Wait()
	close(release)
	wg.Wait()
}

func TestCustomTypeAndExpiredDispatch(t *testing.T) {
	ctx := t.Context()
	d := validDispatch()
	d.TaskType = "shop.catalog.v2"
	kind := api.TaskType(d.TaskType)
	h := &testHandler{taskType: api.ProjectMetadata}
	now := time.Unix(100, 0)
	r := Runtime{
		Store:    NewMemoryStore(),
		Handlers: map[api.TaskType]Handler{kind: h},
		Now:      func() time.Time { return now },
	}
	if _, err := r.Execute(ctx, d); !errors.Is(err, ErrHandlerMissing) {
		t.Fatal(err)
	}
	h.taskType = kind
	for _, change := range []func(*api.Dispatch){
		func(v *api.Dispatch) { v.Deadline = &now },
		func(v *api.Dispatch) { v.LeaseExpiresAt = new(now.Add(-time.Second)) },
	} {
		expired := d
		change(&expired)
		if _, err := r.Execute(ctx, expired); !errors.Is(err, ErrDispatchExpired) {
			t.Fatal(err)
		}
	}
	if h.calls != 0 {
		t.Fatal("不应执行过期或错配任务")
	}
	d.Deadline = new(now.Add(time.Hour))
	if run, err := r.Execute(ctx, d); err != nil || run.State != RunSucceeded || h.calls != 1 {
		t.Fatal(run, err)
	}
	now = now.Add(2 * time.Hour)
	if run, err := r.Execute(ctx, d); err != nil || run.State != RunSucceeded || h.calls != 1 {
		t.Fatal(run, err)
	}
}

type interceptedStore struct {
	Store
	beforeUpdate func(context.Context, Run) error
}

func (s interceptedStore) Update(ctx context.Context, run Run, seq int64) error {
	if err := s.beforeUpdate(ctx, run); err != nil {
		return err
	}
	return s.Store.Update(ctx, run, seq)
}

func TestCancelledRunSavedAfterCancellation(t *testing.T) {
	for _, timeout := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		store := interceptedStore{
			Store: NewMemoryStore(),
			beforeUpdate: func(saveCtx context.Context, run Run) error {
				if run.State.terminal() {
					deadline, ok := saveCtx.Deadline()
					if !ok || time.Until(deadline) > 5*time.Second || saveCtx.Err() != nil {
						t.Fatal("终态写入未使用独立的限时上下文")
					}
				}
				return nil
			},
		}
		r := newRuntime(store, func(ctx context.Context, _ api.Dispatch, p Progress) (Result, error) {
			if timeout {
				return Result{}, context.DeadlineExceeded
			}
			cancel()
			if err := p.Save(Result{}); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			return Result{}, ctx.Err()
		})
		run, err := r.Execute(ctx, validDispatch())
		cancel()
		if err != nil || run.State != RunCancelled || run.ErrorCode != "CANCELLED" {
			t.Fatal(run, err)
		}
		got, err := r.Execute(t.Context(), validDispatch())
		if err != nil || !reflect.DeepEqual(got, run) {
			t.Fatal(got, err)
		}
	}
}

func TestSaveFailureKeepsAttemptForReconciliation(t *testing.T) {
	fault := errors.New("store unavailable")
	for _, stage := range []string{"running", "progress", "terminal"} {
		t.Run(stage, func(t *testing.T) {
			store := interceptedStore{
				Store: NewMemoryStore(),
				beforeUpdate: func(_ context.Context, run Run) error {
					if stage == "running" && run.Sequence == 2 || stage == "progress" && run.Sequence == 3 || stage == "terminal" && run.State.terminal() {
						return fault
					}
					return nil
				},
			}
			calls := 0
			r := newRuntime(store, func(ctx context.Context, d api.Dispatch, p Progress) (Result, error) {
				calls++
				if stage == "progress" {
					for range 2 {
						if err := p.Save(Result{}); !errors.Is(err, fault) {
							t.Fatal(err)
						}
					}
				}
				return Result{ResultRef: "ref/1"}, nil
			})
			run, err := r.Execute(t.Context(), validDispatch())
			if !errors.Is(err, fault) || run.DispatchID == "" || (stage == "terminal" && run.Result.ResultRef != "ref/1") {
				t.Fatal(run, err)
			}
			old, err := r.Execute(t.Context(), validDispatch())
			if !errors.Is(err, ErrReconcile) || old.State.terminal() {
				t.Fatal(old, err)
			}
			if stage == "running" && calls != 0 || stage != "running" && calls != 1 {
				t.Fatal(calls)
			}
		})
	}
}

func TestResumeAcceptedAndGuardExpiredLease(t *testing.T) {
	now := time.Unix(12, 0)
	store := NewMemoryStore()
	h := &testHandler{taskType: api.ProjectMetadata}
	r := &Runtime{
		Store:    store,
		Handlers: map[api.TaskType]Handler{api.ProjectMetadata: h},
		Now:      func() time.Time { return now },
	}
	d := validDispatch()
	d.LeaseExpiresAt = new(now.Add(time.Minute))
	if _, err := r.Resume(t.Context(), d, 1); !errors.Is(err, ErrStaleRun) {
		t.Fatal(err)
	}
	accepted, _, err := store.Begin(t.Context(), d, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Execute(t.Context(), d); !errors.Is(err, ErrReconcile) {
		t.Fatal(err)
	}
	if got, err := r.Resume(t.Context(), d, accepted.Sequence); err != nil || got.State != RunSucceeded || h.calls != 1 {
		t.Fatal(got, err)
	}
	d.DispatchID = "second"
	accepted, _, err = store.Begin(t.Context(), d, now)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Hour)
	if _, err := r.Resume(t.Context(), d, accepted.Sequence); !errors.Is(err, ErrDispatchExpired) || h.calls != 1 {
		t.Fatal(err)
	}
}

func TestInvalidDispatchAndStore(t *testing.T) {
	var r *Runtime
	if _, err := r.Execute(t.Context(), validDispatch()); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatal(err)
	}
	var store *MemoryStore
	if _, _, err := store.Begin(t.Context(), validDispatch(), time.Now()); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatal(err)
	}
	if err := store.Update(t.Context(), Run{}, 0); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatal(err)
	}
	r = &Runtime{Store: store}
	if _, err := r.Execute(t.Context(), validDispatch()); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatal(err)
	}
	d := validDispatch()
	d.TaskType = " "
	if _, err := r.Execute(t.Context(), d); !errors.Is(err, ErrInvalidDispatch) {
		t.Fatal(err)
	}
	if _, _, err := NewMemoryStore().Begin(t.Context(), d, time.Now()); !errors.Is(err, ErrInvalidDispatch) {
		t.Fatal(err)
	}
}

// 模拟首次查询没有记录，原子受理时另一请求已经抢先写入。
type delayedLookup struct{ Store }

func (delayedLookup) Get(context.Context, string) (Run, bool, error) {
	return Run{}, false, nil
}

func TestBeginRace(t *testing.T) {
	store := NewMemoryStore()
	d := validDispatch()
	ctx := t.Context()
	now := time.Now()
	r := newRuntime(delayedLookup{store}, func(context.Context, api.Dispatch, Progress) (Result, error) {
		t.Fatal("不能再次执行已受理的请求")
		return Result{}, nil
	})
	accepted, _, err := store.Begin(ctx, d, now)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := r.Execute(ctx, d); !errors.Is(err, ErrReconcile) || got.State != RunAccepted {
		t.Fatal(got, err)
	}
	other := d
	other.TaskID = "other"
	if _, err := r.Execute(ctx, other); !errors.Is(err, ErrDispatchConflict) {
		t.Fatal(err)
	}
	winner := newRuntime(store, func(context.Context, api.Dispatch, Progress) (Result, error) {
		return Result{ResultRef: "winner"}, nil
	})
	done, err := winner.Resume(ctx, d, accepted.Sequence)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := r.Execute(ctx, d); err != nil || !reflect.DeepEqual(got, done) {
		t.Fatal(got, err)
	}
}

func TestExpiryDuringExecution(t *testing.T) {
	now := time.Unix(1, 0)
	d := validDispatch()
	d.LeaseExpiresAt = new(now.Add(time.Minute))
	d.Deadline = new(now.Add(time.Hour))
	r := newRuntime(NewMemoryStore(), func(ctx context.Context, received api.Dispatch, p Progress) (Result, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("处理器缺少执行时限")
		}
		now = now.Add(2 * time.Minute)
		*received.LeaseExpiresAt = now.Add(time.Hour)
		received.Payload[0] = '!'
		if err := p.Save(Result{}); !errors.Is(err, ErrDispatchExpired) {
			t.Fatal(err)
		}
		return Result{}, nil
	})
	r.Now = func() time.Time { return now }
	got, err := r.Execute(t.Context(), d)
	if err != nil || got.State != RunCancelled || !json.Valid(d.Payload) || d.LeaseExpiresAt.After(now) {
		t.Fatal(got, err)
	}
}

func TestCancelledStoreAndExpiredBegin(t *testing.T) {
	store := NewMemoryStore()
	d := validDispatch()
	now := time.Now()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := store.Begin(ctx, d, now); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, _, err := store.Get(ctx, d.DispatchID); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := store.Update(ctx, Run{}, 0); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	d.LeaseExpiresAt = &now
	if _, _, err := store.Begin(t.Context(), d, now); !errors.Is(err, ErrDispatchExpired) {
		t.Fatal(err)
	}
}
