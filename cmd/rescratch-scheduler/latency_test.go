package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	executorapi "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
	executorhttp "github.com/goplus/rescratch/internal/executor/http"
	schedulerpg "github.com/goplus/rescratch/internal/scheduler/postgres"
	"github.com/goplus/rescratch/internal/scheduler/siteconfig"
	"github.com/goplus/rescratch/internal/testpostgres"
)

// TestDispatchLatency 使用真实派发循环、隔离库和可控 Executor。只测有空位、无上游请求的路径。
func TestDispatchLatency(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	cfg, err := config.LoadScheduler("../../config/scheduler.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err = schedulerpg.ApplySiteConfig(ctx, db, siteconfig.FromConfig(cfg)); err != nil {
		t.Fatal(err)
	}
	p, err := schedulerpg.PublishedPolicy(ctx, db, time.Minute, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	p.BandwidthMode = "enforce"
	core, err := schedulerpg.NewCore(db, p)
	if err != nil {
		t.Fatal(err)
	}
	if err = core.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	site, err := core.Site("site", "stream")
	if err != nil {
		t.Fatal(err)
	}
	var seq atomic.Int64
	received := make(chan time.Time, 1)
	reports := make(chan api.ExecutionReport, 1)
	confirmed := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc := json.NewEncoder(w)
		switch r.URL.Path {
		case executorapi.HeartbeatPath:
			cap := api.ExecutorResources{CPUMillis: new(int64(1000)), MemoryBytes: new(int64(1024)), RxBytesPerSec: new(int64(10000000)), TxBytesPerSec: new(int64(10000000)), Slots: new(int64(1))}
			used := api.ExecutorResources{CPUMillis: new(int64), MemoryBytes: new(int64), RxBytesPerSec: new(int64), TxBytesPerSec: new(int64), Slots: new(int64)}
			_ = enc.Encode(api.ExecutorSnapshot{ExecutorID: "node", SessionID: "process", Sequence: seq.Add(1), State: api.ExecutorReady, Capacity: cap, Used: used, SampledAt: time.Now().UTC(), SampleWindowMS: 100})
		case executorapi.DispatchPath:
			var d api.Dispatch
			if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
				t.Error(err)
				return
			}
			received <- time.Now()
			_ = enc.Encode(map[string]any{"dispatch_id": d.DispatchID, "task_id": d.TaskID, "session_id": d.SessionID, "lease_id": d.LeaseID, "attempt_id": d.AttemptID, "task_type": d.TaskType, "state": "accepted"})
			reports <- api.ExecutionReport{DispatchID: d.DispatchID, SessionID: d.SessionID, LeaseID: d.LeaseID, Sequence: 1, State: api.AttemptSucceeded, DurationMS: new(int64(500)), ActualUsage: api.ResourceVector{api.HTTPRequests: 1}}
		case executorapi.ReportsPath:
			select {
			case report := <-reports:
				_ = enc.Encode([]api.ExecutionReport{report})
			default:
				_ = enc.Encode([]api.ExecutionReport{})
			}
		case executorapi.ConfirmPath:
			var ack executorapi.Confirmation
			if err := json.NewDecoder(r.Body).Decode(&ack); err != nil || ack.Quarantine {
				t.Error(err, ack)
			}
			_ = enc.Encode(ack)
			confirmed <- struct{}{}
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	adapter := executorhttp.Client{BaseURL: server.URL, Token: "private-test-scheduler-token", HTTP: server.Client()}
	wake := make(chan struct{}, 1)
	nodes := make(chan string, 1)
	done := make(chan error, 2)
	go func() { done <- dispatch(ctx, core, p, adapter, nodes, wake) }()
	go func() { done <- settle(ctx, core, adapter, nodes, wake) }()
	defer func() { cancel(); <-done; <-done }()
	for _, notify := range []bool{true, false} {
		var samples []time.Duration
		for i := 0; i < 20; i++ {
			// 等本轮结算触发的唤醒被消费，再提交下一单。
			time.Sleep(25 * time.Millisecond)
			start := time.Now()
			_, err := site.SubmitTask(ctx, api.TaskSpec{Submitter: "site", WorkKey: fmt.Sprintf("%t-%d", notify, i), TaskType: "scratch.project.metadata.v1", Group: "scratch-discovery", Payload: json.RawMessage(`{"id":1}`), ExpectedValue: 1, EligibleAt: start.UTC()})
			if err != nil {
				t.Fatal(err)
			}
			if notify {
				select {
				case wake <- struct{}{}:
				default:
				}
			}
			select {
			case at := <-received:
				samples = append(samples, at.Sub(start))
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			select {
			case <-confirmed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		slices.Sort(samples)
		t.Logf("notify=%t n=%d p95=%s max=%s", notify, len(samples), samples[18], samples[19])
	}
}
