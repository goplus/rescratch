package executor

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func persistentDispatch() api.Dispatch {
	d := withCheckpoint()
	d.DispatchID, d.TaskID, d.AttemptID, d.LeaseID, d.SessionID = uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	d.LeaseExpiresAt = new(time.Now().Add(time.Minute))
	d.Payload = json.RawMessage(`{"id":1234567890123456789,"ratio":1.00}`)
	return d
}

func TestPostgresDispatchIdentityAndOutbox(t *testing.T) {
	ctx := t.Context()
	s := &PostgresStore{DB: testpostgres.New(t, "../../migrations"), ExecutorID: "a"}
	other := &PostgresStore{DB: s.DB, ExecutorID: "b"}
	d := persistentDispatch()
	now := time.Now()
	var wg sync.WaitGroup
	var winners atomic.Int32
	for range 8 {
		wg.Go(func() {
			r, reuse, err := s.Begin(ctx, d, now)
			if err != nil || r.State != RunAccepted || !r.matches(d) {
				t.Errorf("并发受理失败 %v %+v", err, r)
			} else if !reuse {
				winners.Add(1)
			}
		})
	}
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatal("派发重复受理", winners.Load())
	}
	if _, found, err := other.Get(ctx, d.DispatchID); err != nil || found {
		t.Fatal("其他节点看到了派发", err)
	}
	if _, _, err := other.Begin(ctx, d, now); !errors.Is(err, ErrDispatchConflict) {
		t.Fatal(err)
	}
	conflict := d
	conflict.Payload = json.RawMessage(`{"id":1234567890123456789,"ratio":1}`)
	if _, _, err := s.Begin(ctx, conflict, now); !errors.Is(err, ErrDispatchConflict) {
		t.Fatal(err)
	}
	if _, _, err := s.Begin(ctx, validDispatch(), now); !errors.Is(err, ErrInvalidDispatch) {
		t.Fatal(err)
	}
	if _, _, err := s.Begin(ctx, persistentDispatch(), now.Add(time.Hour)); !errors.Is(err, ErrDispatchExpired) {
		t.Fatal(err)
	}
	if _, reused, err := s.Begin(ctx, d, now.Add(time.Hour)); err != nil || !reused {
		t.Fatal("过期的重投应读到已接受的派发", err)
	}
	r, _, _ := s.Get(ctx, d.DispatchID)
	r.State = RunRunning
	r.Sequence++
	r.Result.ResultRef = "stage"
	if err := s.Update(ctx, r, 1); err != nil {
		t.Fatal(err)
	}
	if _, found, err := s.FindResult(ctx, "stage"); err != nil || found {
		t.Fatal("不应暴露阶段引用", err)
	}
	if err := s.Update(ctx, r, 1); !errors.Is(err, ErrStaleRun) {
		t.Fatal(err)
	}
	next, err := r.advance(Result{ActualUsage: api.ResourceVector{api.HTTPRequests: 2}, ActualDurationMS: new(int64(123)),
		Facts: json.RawMessage(`{"count":2}`), ResultRef: "result/1"}, now.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	next.State = RunSucceeded
	if err = s.Update(ctx, next, 2); err != nil {
		t.Fatal(err)
	}
	if err = s.Update(ctx, next, 2); !errors.Is(err, ErrStaleRun) {
		t.Fatal("终态被改写", err)
	}
	if r, found, err := s.FindResult(ctx, "result/1"); err != nil || !found || r.State != RunSucceeded || r.Result.ActualUsage[api.HTTPRequests] != 2 {
		t.Fatal(r, found, err)
	}
	for range 2 {
		batch, err := s.PendingReports(ctx)
		if err != nil || len(batch) != 1 || batch[0].Sequence != 3 || batch[0].SessionID != d.SessionID || batch[0].ResultRef != "result/1" || batch[0].CheckpointVersion != 5 {
			t.Fatal(batch, err)
		}
	}
	if err = s.ConfirmReport(ctx, d.DispatchID, 2); !errors.Is(err, ErrStaleRun) {
		t.Fatal(err)
	}
	for range 2 {
		if err = s.ConfirmReport(ctx, d.DispatchID, 3); err != nil {
			t.Fatal(err)
		}
	}
	if batch, err := s.PendingReports(ctx); err != nil || len(batch) != 0 {
		t.Fatal(batch, err)
	}
}

func waitIdle(t *testing.T, w *Workers) {
	t.Helper()
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		if w.Active() == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("执行位未释放")
}

func TestRestartResumesCheckpointUnderNodeLock(t *testing.T) {
	ctx := t.Context()
	s := &PostgresStore{DB: testpostgres.New(t, "../../migrations"), ExecutorID: "a"}
	leader, unlock, err := s.LockNode(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, release, err := s.LockNode(ctx); err == nil {
		release()
		t.Fatal("同一节点重复启动")
	}
	d := persistentDispatch()
	saved := make(chan struct{})
	rt := newRuntime(s, func(ctx context.Context, _ api.Dispatch, p Progress) (Result, error) {
		err := p.Save(Result{Checkpoint: json.RawMessage(`{"cursor":11}`), CheckpointVersion: 6, ActualUsage: api.ResourceVector{api.HTTPRequests: 1}})
		if err != nil {
			t.Error(err)
		}
		close(saved)
		<-ctx.Done()
		return Result{}, ctx.Err()
	})
	rt.PauseOnShutdown = true
	workers := NewWorkers(leader, 1)
	if _, err := workers.Dispatch(ctx, rt, d); err != nil {
		t.Fatal(err)
	}
	select {
	case <-saved:
	case <-time.After(3 * time.Second):
		t.Fatal("等待断点超时")
	}
	if err := workers.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	unlock()
	if run, ok, err := s.Get(ctx, d.DispatchID); err != nil || !ok || run.State != RunRunning || run.CheckpointVersion != 6 {
		t.Fatal(run, err)
	}
	next, release, err := s.LockNode(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	workers = NewWorkers(next, 2)
	defer workers.Shutdown(ctx)
	var calls atomic.Int32
	rt = newRuntime(s, func(ctx context.Context, request api.Dispatch, p Progress) (Result, error) {
		calls.Add(1)
		if p.DispatchID != d.DispatchID || p.TaskID != d.TaskID || p.Previous.ActualUsage[api.HTTPRequests] != 1 ||
			request.CheckpointVersion != 6 || string(request.Checkpoint) != `{"cursor":11}` {
			t.Error("恢复未沿用原断点或计量")
		}
		return Result{ResultRef: "ref"}, nil
	})
	for range 2 {
		if err := workers.Recover(ctx, rt, s); err != nil {
			t.Fatal(err)
		}
	}
	waitIdle(t, workers)
	if run, err := workers.Dispatch(ctx, rt, d); err != nil || run.State != RunSucceeded || calls.Load() != 1 {
		t.Fatal(run, err, calls.Load())
	}
	for _, deadline := range []bool{true, false} {
		stale := persistentDispatch()
		if deadline {
			stale.Deadline = stale.LeaseExpiresAt
		}
		if _, _, err := s.Begin(ctx, stale, time.Now()); err != nil {
			t.Fatal(err)
		}
		rt.Now = func() time.Time { return time.Now().Add(time.Hour) }
		if err := workers.Recover(ctx, rt, s); err != nil {
			t.Fatal(err)
		}
		run, ok, err := s.Get(ctx, stale.DispatchID)
		if err != nil || !ok || !run.State.terminal() || deadline != (run.State == RunCancelled) || deadline != (run.RetryAt == nil) || calls.Load() != 1 {
			t.Fatal(run, err, calls.Load())
		}
	}
}

func TestMemoryResultsAndWorkerShutdown(t *testing.T) {
	ctx := t.Context()
	s := NewMemoryStore()
	rt := newRuntime(s, func(ctx context.Context, d api.Dispatch, p Progress) (Result, error) {
		return Result{ResultRef: "same"}, nil
	})
	now := time.Now()
	rt.Now = func() time.Time { return now }
	for _, id := range []string{"b", "a"} {
		d := validDispatch()
		d.DispatchID = id
		if _, err := rt.Execute(ctx, d); err != nil {
			t.Fatal(err)
		}
	}
	if r, ok, err := s.FindResult(ctx, "same"); err != nil || !ok || r.DispatchID != "b" {
		t.Fatal(r, err)
	}
	now = now.Add(time.Second)
	d := validDispatch()
	d.DispatchID = "0"
	if _, err := rt.Execute(ctx, d); err != nil {
		t.Fatal(err)
	}
	if r, ok, err := s.FindResult(ctx, "same"); err != nil || !ok || r.DispatchID != "0" {
		t.Fatal(r, err)
	}
	if _, ok, err := s.FindResult(ctx, " "); err != nil || ok {
		t.Fatal(ok, err)
	}
	w := NewWorkers(ctx, 1)
	rt = newRuntime(s, func(context.Context, api.Dispatch, Progress) (Result, error) { panic("interrupted") })
	if _, err := w.Dispatch(ctx, rt, validDispatch()); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, w)
	if err := w.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if r, err := w.Dispatch(ctx, rt, validDispatch()); err != nil || r.State != RunRunning {
		t.Fatal(r, err)
	}
}

func TestFenceOrdersLateDispatch(t *testing.T) {
	ctx := t.Context()
	s := &PostgresStore{DB: testpostgres.New(t, "../../migrations"), ExecutorID: "test"}
	for i := 0; i < 16; i++ {
		d := persistentDispatch()
		started := make(chan error, 1)
		go func() { _, _, err := s.Begin(ctx, d, time.Now()); started <- err }()
		disposition, err := s.Fence(ctx, d.DispatchID, d.SessionID)
		first := <-started
		if err != nil {
			t.Fatal(err)
		}
		_, _, later := s.Begin(ctx, d, time.Now())
		switch disposition {
		case api.Rejected:
			if !errors.Is(first, ErrDispatchConflict) || !errors.Is(later, ErrDispatchConflict) {
				t.Fatal("封存后仍能受理", first, later)
			}
		case api.Accepted:
			if first != nil || later != nil {
				t.Fatal("受理后不能封存", first, later)
			}
		default:
			t.Fatal(disposition)
		}
	}
	d := persistentDispatch()
	if _, _, err := s.Begin(ctx, d, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Fence(ctx, d.DispatchID, "another"); !errors.Is(err, ErrDispatchConflict) {
		t.Fatal(err)
	}
	if _, err := s.Fence(ctx, "bad", ""); !errors.Is(err, ErrInvalidDispatch) {
		t.Fatal(err)
	}
}
