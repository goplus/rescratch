package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	executorapi "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
	executorhttp "github.com/goplus/rescratch/internal/executor/http"
	"github.com/goplus/rescratch/internal/scheduler"
	pg "github.com/goplus/rescratch/internal/scheduler/postgres"
)

// 每个节点各自保存受理记录。模拟接单后响应丢失、离线及恢复，不依赖真实采集服务。
type testNode struct {
	sync.Mutex
	id                             string
	seq                            int64
	slots                          *int64
	runs                           []executor.Run
	offline, loseReply, failLookup bool
	lookups                        int
}

func (n *testNode) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n.Lock()
	defer n.Unlock()
	if n.offline {
		w.WriteHeader(503)
		return
	}
	enc := json.NewEncoder(w)
	switch r.URL.Path {
	case executorapi.HeartbeatPath:
		n.seq++
		resources := func(v int64) *api.ExecutorResources {
			return &api.ExecutorResources{CPUMillis: &v, MemoryBytes: &v, RxBytesPerSec: &v, TxBytesPerSec: &v, Slots: &v}
		}
		capacity := resources(1000)
		capacity.Slots = n.slots
		_ = enc.Encode(api.ExecutorSnapshot{ExecutorID: n.id, SessionID: "process-" + n.id, Sequence: n.seq, State: api.ExecutorReady,
			SampledAt: time.Now().UTC().Add(-time.Second), SampleWindowMS: 1000, Capacity: *capacity, Used: *resources(0)})
	case executorapi.ReportsPath:
		_ = enc.Encode([]api.ExecutionReport{})
	case executorapi.DispatchPath:
		var d api.Dispatch
		if json.NewDecoder(r.Body).Decode(&d) != nil {
			w.WriteHeader(400)
			return
		}
		run := executor.Run{TaskID: d.TaskID, AttemptID: d.AttemptID, DispatchID: d.DispatchID, LeaseID: d.LeaseID, SessionID: d.SessionID, TaskType: api.TaskType(d.TaskType), State: executor.RunAccepted, Sequence: 1}
		n.runs = append(n.runs, run)
		if n.loseReply {
			w.WriteHeader(503)
			return
		}
		_ = enc.Encode(run)
	default:
		n.lookups++
		if n.failLookup {
			w.WriteHeader(503)
			return
		}
		for _, run := range n.runs {
			if r.URL.Path == executorapi.DispatchPath+"/"+run.DispatchID {
				_ = enc.Encode(run)
				return
			}
		}
		http.NotFound(w, r)
	}
}

func TestDispatchFailoverAndLegacySettlement(t *testing.T) {
	db, _ := schedulerDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	p, err := pg.PublishedPolicy(ctx, db, 15*time.Second, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	core, err := pg.NewCore(db, p)
	if err != nil {
		t.Fatal(err)
	}
	if err = core.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	site, err := core.Site("scratch", "scratch-discovery")
	if err != nil {
		t.Fatal(err)
	}
	submit := func(key string) string {
		t.Helper()
		ref, err := site.SubmitTask(ctx, api.TaskSpec{Submitter: "scratch", WorkKey: key, TaskType: string(api.ProjectMetadata), Group: "scratch-discovery", Payload: json.RawMessage(`{"id":1}`), ExpectedValue: 1, EligibleAt: time.Now().UTC().Add(-time.Minute), EstimatedUsage: api.ResourceVector{api.HTTPRequests: 1}})
		if err != nil {
			t.Fatal(err)
		}
		return ref.TaskID
	}
	nodes := map[string]*executorRuntime{}
	ids := map[string]string{}
	l := &loops{clients: map[string]executorhttp.Client{}, nodes: map[string]*nodeState{}, active: map[string]bool{}}
	step := func() (*scheduler.Delivery, error) {
		l.core = core
		for endpoint, n := range nodes {
			if err := pollExecutor(ctx, core, p, endpoint, ids[endpoint], n); err != nil {
				return nil, err
			}
			state := l.nodes[endpoint]
			state.id, state.session = n.verified, n.session
		}
		for endpoint := range nodes {
			if err := l.reconcile(ctx, endpoint); err != nil {
				return nil, err
			}
		}
		router, opt, _ := l.snapshot()
		opt.Limit = 1
		ds, err := l.reserve(ctx, opt)
		if err != nil || len(ds) == 0 {
			return nil, err
		}
		d := ds[0]
		l.send(ctx, router, d, time.Now())
		return d, err
	}
	add := func(n *testNode) string {
		srv := httptest.NewServer(n)
		t.Cleanup(srv.Close)
		nodes[srv.URL] = &executorRuntime{client: executorhttp.Client{BaseURL: srv.URL, Token: "scheduler-token-123456", HTTP: srv.Client()}}
		ids[srv.URL] = n.id
		l.nodes[srv.URL] = &nodeState{}
		l.clients[srv.URL] = nodes[srv.URL].client
		return srv.URL
	}
	a := &testNode{id: "A", slots: new(int64(4)), loseReply: true}
	urlA := add(a)
	round := func(wantID, task string) *scheduler.Delivery {
		t.Helper()
		d, err := step()
		if err != nil || (wantID == "" && d != nil) || (wantID != "" && (d == nil || d.Target.ExecutorID != wantID || d.Dispatch.TaskID != task || d.State != api.Accepted)) {
			t.Fatalf("期望节点 %s 任务 %s，得到 %+v, %v", wantID, task, d, err)
		}
		return d
	}
	round("", "")
	// 旧 CLI 将尾斜杠保存在节点地址中，预留必须持久化原地址。
	if _, err = db.Exec("UPDATE scheduler.executors SET endpoint=endpoint||'/' WHERE id='A'"); err != nil {
		t.Fatal(err)
	}
	first := submit("first")
	d, err := (scheduler.Dispatcher{Outbox: core, Adapter: executorhttp.Router{Clients: map[string]executorhttp.Client{urlA: nodes[urlA].client}, Verified: ids}}).DispatchNext(ctx)
	if err == nil || d == nil || d.State != api.Unknown || d.Target.Endpoint != urlA+"/" || d.Dispatch.TaskID != first {
		t.Fatal(d, err)
	}
	// 新进程用 YAML 地址接管，在途任务仍需按原会话查询。
	core, err = pg.NewCore(db, p)
	if err != nil {
		t.Fatal(err)
	}
	if err = core.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	nodes[urlA] = &executorRuntime{client: nodes[urlA].client}
	b := &testNode{id: "B", slots: new(int64(4))}
	add(b)
	a.Lock()
	a.failLookup = true
	a.Unlock()
	round("B", submit("lookup-failed"))
	if l.nodes[urlA].delay == 0 {
		t.Fatal("对账失败未对原节点退避")
	}
	a.Lock()
	a.offline = true
	a.Unlock()
	l.nodes[urlA].retryAt = time.Time{}
	round("B", submit("offline"))
	var holds int
	if err = db.QueryRow("SELECT reserved FROM scheduler.resource_pools WHERE id='scratch-projects'").Scan(&holds); err != nil || holds != 3 {
		t.Fatal("离线节点预留被释放", holds, err)
	}
	if got, err := core.Lookup(ctx, d.Dispatch.DispatchID); err != nil || got.State != api.Unknown {
		t.Fatal(got, err)
	}
	a.Lock()
	if len(a.runs) != 1 || a.lookups != 1 {
		a.Unlock()
		t.Fatal("原节点接单或查询次数不符")
	}
	a.offline, a.failLookup, a.loseReply = false, false, false
	a.runs[0].State = executor.RunSucceeded
	a.runs[0].Sequence++
	a.runs[0].Result.ActualUsage = api.ResourceVector{api.HTTPRequests: 1}
	report := a.runs[0].Report()
	a.Unlock()
	l.nodes[urlA].retryAt = time.Time{}
	round("A", submit("recovered"))
	if err = core.AcceptFinal(ctx, "A", urlA, report); err != nil {
		t.Fatal("旧地址终态重报", err)
	}
	for _, bad := range [][2]string{{"B", urlA}, {"A", urlA + "/other"}} {
		if err = core.AcceptFinal(ctx, bad[0], bad[1], report); !errors.Is(err, pg.ErrStaleReport) {
			t.Fatal("错误来源", err)
		}
	}
	var attempts, events int
	if err = db.QueryRow(`SELECT (SELECT count(*) FROM scheduler.task_attempts WHERE task_id=$1),
 (SELECT count(*) FROM scheduler.events WHERE task_id=$1 AND event_type='task_succeeded')`, first).Scan(&attempts, &events); err != nil || attempts != 1 || events != 1 {
		t.Fatal(attempts, events, err)
	}
	// B 停止接单后，A 的空缺和零槽位都必须覆盖此前可用的快照。
	b.Lock()
	b.slots = new(int64(0))
	b.Unlock()
	pending := submit("slots")
	for _, slots := range []*int64{nil, new(int64(0))} {
		a.Lock()
		a.slots = slots
		a.Unlock()
		round("", "")
		if got, err := core.Reserve(ctx); err != nil || got != nil {
			t.Fatal("数据库仍可选中缺测节点", got, err)
		}
	}
	a.Lock()
	a.slots = new(int64(4))
	a.Unlock()
	round("A", pending)
	// 两台负载相同时按 ID 选 A。响应丢失后，另一台无需等待全局退避。
	b.Lock()
	b.slots = new(int64(4))
	b.Unlock()
	a.Lock()
	a.loseReply = true
	a.Unlock()
	lost := submit("lost-response")
	got, err := step()
	if err != nil || got == nil || got.Dispatch.TaskID != lost || got.Target.ExecutorID != "A" || got.State != api.Unknown || l.nodes[urlA].delay == 0 {
		t.Fatal(got, err)
	}
	round("B", submit("after-lost-response"))
}
