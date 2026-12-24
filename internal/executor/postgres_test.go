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
	batch, err := s.PendingReports(ctx)
	if err != nil || len(batch) != 1 || batch[0].State != api.AttemptRunning || batch[0].ResultRef != "" {
		t.Fatal(batch, err)
	}
	for range 2 {
		if err = s.ConfirmReport(ctx, d.DispatchID, 2); err != nil {
			t.Fatal(err)
		}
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
	if _, err = s.DB.Exec("UPDATE sync.collection_runs SET report_status='pending' WHERE dispatch_id=$1", d.DispatchID); err != nil {
		t.Fatal(err)
	}
	if err = s.QuarantineReport(ctx, d.DispatchID, 2); err != nil {
		t.Fatal(err)
	}
	if err = s.Update(ctx, next, 2); err != nil {
		t.Fatal(err)
	}
	if err = s.Update(ctx, next, 2); !errors.Is(err, ErrStaleRun) {
		t.Fatal("终态被改写", err)
	}
	if r, found, err := s.FindResult(ctx, "result/1"); err != nil || !found || r.State != RunSucceeded || r.Result.ActualUsage[api.HTTPRequests] != 2 {
		t.Fatal(r, found, err)
	}
	for i := range 2 {
		if i == 1 {
			if _, err = s.DB.Exec("UPDATE sync.collection_runs SET report_retry_at=now() WHERE dispatch_id=$1", d.DispatchID); err != nil {
				t.Fatal(err)
			}
		}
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

func TestProgressRenewsWithoutCheckpoint(t *testing.T) {
	ctx := t.Context()
	s := &PostgresStore{DB: testpostgres.New(t, "../../migrations"), ExecutorID: "node"}
	d := persistentDispatch()
	now := time.Now()
	rt := newRuntime(s, func(ctx context.Context, in api.Dispatch, p Progress) (Result, error) {
		if in.LeaseExpiresAt != nil || in.Deadline == nil {
			t.Fatal("处理器没有沿用任务截止时间")
		}
		deadline := time.After(3 * time.Second)
		for {
			select {
			case <-deadline:
				t.Fatal("未收到周期进度")
			case <-time.After(time.Millisecond):
			}
			batch, err := s.PendingReports(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(batch) == 1 && batch[0].Sequence > 2 {
				if batch[0].State != api.AttemptRunning || batch[0].CheckpointVersion != d.CheckpointVersion {
					t.Fatal(batch)
				}
				return Result{ResultRef: "done"}, nil
			}
		}
	})
	d.LeaseExpiresAt = new(now.Add(time.Second))
	d.Deadline = new(now.Add(time.Hour))
	rt.ProgressInterval = 20 * time.Millisecond
	rt.Now = func() time.Time { return now }
	r, err := rt.Execute(ctx, d)
	if err != nil || r.State != RunSucceeded {
		t.Fatal(r, err)
	}
	batch, err := s.PendingReports(ctx)
	if err != nil || len(batch) != 1 || batch[0].State != api.AttemptSucceeded {
		t.Fatal(batch, err)
	}
}

func TestUnavailableExecutorStore(t *testing.T) {
	var s *PostgresStore
	ctx := t.Context()
	_, _, a := s.Begin(ctx, api.Dispatch{}, time.Now())
	_, _, b := s.Get(ctx, "")
	_, _, c := s.FindResult(ctx, "")
	_, d := s.PendingReports(ctx)
	_, e := s.Fence(ctx, "", "")
	_, _, f := s.LockNode(ctx)
	for _, err := range []error{a, b, c, d, e, f, s.QuarantineReport(ctx, "", 1), s.ConfirmReport(ctx, "", 1), s.Update(ctx, Run{}, 0)} {
		if !errors.Is(err, ErrStoreUnavailable) {
			t.Fatal(err)
		}
	}
}

func TestExecutorRejectsCorruptSnapshotsAndCancelledWrites(t *testing.T) {
	s := &PostgresStore{DB: testpostgres.New(t, "../../migrations"), ExecutorID: "a"}
	ctx := t.Context()
	d := persistentDispatch()
	if _, found, err := s.Get(ctx, "bad"); err != nil || found {
		t.Fatal(err)
	}
	if _, found, err := s.FindResult(ctx, " "); err != nil || found {
		t.Fatal(err)
	}
	if err := s.ConfirmReport(ctx, "", 0); !errors.Is(err, ErrStaleRun) {
		t.Fatal(err)
	}
	if err := s.Update(ctx, Run{DispatchID: d.DispatchID}, 1); !errors.Is(err, ErrStaleRun) {
		t.Fatal(err)
	}
	r, _, err := s.Begin(ctx, d, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	other := &PostgresStore{DB: s.DB, ExecutorID: "other"}
	if _, err = other.Fence(ctx, d.DispatchID, d.SessionID); !errors.Is(err, ErrDispatchConflict) {
		t.Fatal(err)
	}
	w := NewWorkers(ctx, 1)
	defer w.Shutdown(ctx)
	for _, raw := range []string{`{}`, `{"sequence":"invalid"}`} {
		if _, err = s.DB.Exec(`UPDATE sync.collection_runs SET run_snapshot=$1 WHERE dispatch_id=$2`, raw, d.DispatchID); err != nil {
			t.Fatal(err)
		}
		if err = w.Recover(ctx, &Runtime{}, s); !errors.Is(err, ErrStoreUnavailable) {
			t.Fatal(err)
		}
		if err = s.Update(ctx, r, 1); !errors.Is(err, ErrStoreUnavailable) {
			t.Fatal(err)
		}
	}
	stop, cancel := context.WithCancel(ctx)
	cancel()
	_, _, a := s.Begin(stop, d, time.Now())
	_, _, b := s.Get(stop, d.DispatchID)
	_, _, c := s.LockNode(stop)
	_, e := s.PendingReports(stop)
	_, f := s.Fence(stop, d.DispatchID, d.SessionID)
	for _, err := range []error{a, b, c, e, f, s.Update(stop, r, 1), s.QuarantineReport(stop, d.DispatchID, 1), s.ConfirmReport(stop, d.DispatchID, 1), w.Recover(stop, &Runtime{}, s)} {
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}

func TestReportBackoffAndIsolation(t *testing.T) {
	ctx := t.Context()
	s := &PostgresStore{DB: testpostgres.New(t, "../../migrations"), ExecutorID: "node"}
	// 最早 128 条均未确认。最后一条即使在首批重试到期之后也必须排在它们之前。
	_, err := s.DB.Exec(`INSERT INTO sync.collection_runs
 (run_id,dispatch_id,executor_id,config_path,configured_project_count,status,started_at,requested_rps,worker_count,report_status,report_sequence,report_payload)
 SELECT id,id,'node','executor',1,'executing',now()-i*interval '1 minute',1,1,'pending',2,
 jsonb_build_object('dispatch_id',id,'sequence',2,'state','running')
 FROM (SELECT gen_random_uuid() AS id,i FROM generate_series(1,129) i) q`)
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.PendingReports(ctx)
	if err != nil || len(first) != 128 {
		t.Fatal(len(first), err)
	}
	second, err := s.PendingReports(ctx)
	if err != nil || len(second) != 1 {
		t.Fatal(len(second), err)
	}
	for _, r := range first {
		if r.DispatchID == second[0].DispatchID {
			t.Fatal("重试阻塞后续报告")
		}
	}
	if err = s.ConfirmReport(ctx, second[0].DispatchID, 2); err != nil {
		t.Fatal(err)
	}
	id := first[0].DispatchID
	if _, err = s.DB.Exec(`UPDATE sync.collection_runs SET report_retry_at=now()+interval '1 hour' WHERE report_status='pending'`); err != nil {
		t.Fatal(err)
	}
	for _, seconds := range []int{2, 4, 8, 16, 30, 30} {
		if _, err = s.DB.Exec(`UPDATE sync.collection_runs SET report_retry_at=now() WHERE dispatch_id=$1`, id); err != nil {
			t.Fatal(err)
		}
		rows, err := s.PendingReports(ctx)
		if err != nil || len(rows) != 1 || rows[0].DispatchID != id {
			t.Fatal(rows, err)
		}
		var delay float64
		if err = s.DB.QueryRow("SELECT extract(epoch FROM report_retry_at-now()) FROM sync.collection_runs WHERE dispatch_id=$1", id).Scan(&delay); err != nil || delay > float64(seconds) || delay < float64(seconds-1) {
			t.Fatal(delay, err)
		}
	}
	other := PostgresStore{DB: s.DB, ExecutorID: "other"}
	for _, err := range []error{other.QuarantineReport(ctx, id, 2), s.QuarantineReport(ctx, id, 1), s.QuarantineReport(ctx, "", 2), s.QuarantineReport(ctx, second[0].DispatchID, 2)} {
		if !errors.Is(err, ErrStaleRun) {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err = s.QuarantineReport(ctx, id, 2); err != nil {
			t.Fatal(err)
		}
	}
	if err = s.ConfirmReport(ctx, id, 2); !errors.Is(err, ErrStaleRun) {
		t.Fatal(err)
	}
	if _, err = s.DB.Exec(`UPDATE sync.collection_runs SET report_payload='{}',report_retry_at=NULL WHERE dispatch_id=$1`, first[1].DispatchID); err != nil {
		t.Fatal(err)
	}
	if rows, err := s.PendingReports(ctx); err != nil || len(rows) != 0 {
		t.Fatal(rows, err)
	}
	var count int
	if err = s.DB.QueryRow("SELECT count(*) FROM sync.collection_runs WHERE report_status='quarantined' AND report_payload IS NOT NULL").Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
}
