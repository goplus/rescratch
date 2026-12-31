package collect

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	d "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
)

func TestRefreshSlotHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		w := &Worker{Checkers: 1}
		w.ApplyExecutorLimits(time.Minute, 1)
		release := make(chan struct{})
		start := func() *atomic.Int32 {
			var calls atomic.Int32
			go func() {
				x := &execution{w: w}
				err := x.runMetadata(ctx, 10, true, func(ctx context.Context, i int, _ *meter) error {
					calls.Add(1)
					if i != 0 {
						select {
						case <-release:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					<-ctx.Done()
					return ctx.Err()
				})
				if !errors.Is(err, context.Canceled) {
					t.Errorf("unexpected result %v", err)
				}
			}()
			synctest.Wait()
			return &calls
		}
		first, second := start(), start()
		check := func(a, b int32) {
			t.Helper()
			synctest.Wait()
			if first.Load() != a || second.Load() != b {
				t.Fatalf("started (%d, %d), want (%d, %d)", first.Load(), second.Load(), a, b)
			}
		}
		check(2, 1)
		release <- struct{}{}
		check(2, 2)
		release <- struct{}{}
		check(3, 2)
		cancel()
		synctest.Wait()
		if len(w.refreshSlots) != 0 {
			t.Fatal("leaked slot")
		}
	})
}

func TestRefreshSharedSlots(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	w := &Worker{Checkers: 2}
	w.ApplyExecutorLimits(time.Minute, 1)
	ready := make(chan struct{}, 4)
	release := make(chan struct{})
	finished := make(chan error, 2)
	for range 2 {
		go func() {
			x := &execution{w: w, started: time.Now(), baseline: new([2]int64)}
			var checkpoints []int
			x.progress.Save = func(r executor.Result) error {
				var cp executionCheckpoint
				if err := json.Unmarshal(r.Checkpoint, &cp); err != nil {
					return err
				}
				checkpoints = append(checkpoints, cp.Done)
				return nil
			}
			var seen [201]atomic.Bool
			err := x.runMetadata(ctx, len(seen), true, func(ctx context.Context, i int, m *meter) error {
				if seen[i].Swap(true) {
					return errors.New("duplicate item")
				}
				if ctx.Value(meterKey{}) != m {
					return errors.New("unexpected context meter")
				}
				measure := m.measureItem()
				m.requests.Add(1)
				m.download.Add(int64(i))
				m.upload.Add(2)
				if i < 3 {
					select {
					case ready <- struct{}{}:
					case <-ctx.Done():
						return ctx.Err()
					}
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if u := measure(); u.Requests != 1 || u.Upload != 2 || u.Download != int64(i) {
					return errors.New("mixed item usage")
				}
				return nil
			})
			if err == nil && (!slices.Equal(checkpoints, []int{100, 200, 201}) || x.meter.requests.Load() != 201 || x.meter.upload.Load() != 402 || x.meter.download.Load() != 20100) {
				err = errors.New("incorrect checkpoints or usage")
			}
			finished <- err
		}()
	}
	for range 4 {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if len(w.refreshSlots) != 2 {
		t.Fatal("expected both shared slots occupied")
	}
	close(release)
	for range 2 {
		if err := <-finished; err != nil {
			t.Fatal(err)
		}
	}
	if len(w.refreshSlots) != 0 {
		t.Fatal("leaked slot")
	}
}

func TestRefreshCheckpointFailure(t *testing.T) {
	w := &Worker{Checkers: 2}
	w.ApplyExecutorLimits(time.Minute, 1)
	want := errors.New("checkpoint failed")
	x := &execution{w: w, started: time.Now(), baseline: new([2]int64)}
	x.progress.Save = func(executor.Result) error { return want }
	err := x.runMetadata(t.Context(), 201, true, func(context.Context, int, *meter) error { return nil })
	if !errors.Is(err, want) || len(w.refreshSlots) != 0 || x.done != 100 {
		t.Fatal(err, len(w.refreshSlots), x.done)
	}
}

func TestRefreshMetadataDispatch(t *testing.T) {
	db, run, cfg, c := workerWithPorts(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var calls atomic.Int32
	ready := make(chan struct{})
	cfg.Client.Transport = stageTransport(func(r *http.Request) (*http.Response, error) {
		if calls.Add(1) == 3 {
			close(ready)
		}
		select {
		case <-ready:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
		return &http.Response{StatusCode: 500, Body: io.NopCloser(strings.NewReader("failed"))}, nil
	})
	w := NewWorker(db, cfg, nil, c)
	w.Checkers = 2
	w.ApplyExecutorLimits(time.Minute, 1)
	op := handler.Registry(w.Operations())[api.ProjectMetadata]
	p := executor.Progress{DispatchID: run.String(), TaskID: run.String(), Save: func(executor.Result) error { return nil }}
	dispatch := api.Dispatch{Payload: json.RawMessage(`{"ProjectIDs":[11,12,13]}`)}
	for range 2 {
		result, err := op.Execute(ctx, dispatch, p)
		if err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 3 || result.ActualUsage[api.HTTPRequests] != 3 {
			t.Fatal(calls.Load(), result.ActualUsage)
		}
		p.Previous = result
	}
	for _, id := range []int{11, 12, 13} {
		var raw []byte
		if err := db.QueryRowContext(ctx, "SELECT result_detail FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2", run, id).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		var item d.MetadataResult
		if err := json.Unmarshal(raw, &item); err != nil || item.Usage == nil || item.Usage.Requests != 1 || item.Outcome != d.OutcomeUnknown {
			t.Fatal(err, string(raw))
		}
	}
}

func TestSingleMetadataResultReplay(t *testing.T) {
	db, run, cfg, c := workerWithPorts(t)
	cfg.Client.Transport = stageTransport(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 500, Body: io.NopCloser(strings.NewReader("failed"))}, nil
	})
	w := NewWorker(db, cfg, nil, c)
	op := handler.Registry(w.Operations())[api.ProjectMetadata]
	p := executor.Progress{DispatchID: run.String(), TaskID: run.String(), Save: func(executor.Result) error { return nil }}
	for range 2 {
		result, err := op.Execute(t.Context(), api.Dispatch{Payload: json.RawMessage(`{"project_id":11}`)}, p)
		if err != nil {
			t.Fatal(err)
		}
		var facts struct {
			Outcome string
			Count   int
		}
		if err = json.Unmarshal(result.Facts, &facts); err != nil || facts.Outcome != "unknown" || facts.Count != 1 {
			t.Fatal(string(result.Facts), err)
		}
		p.Previous = result
	}
}
