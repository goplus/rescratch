package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	ea "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
	eh "github.com/goplus/rescratch/internal/executor/http"
	pg "github.com/goplus/rescratch/internal/scheduler/postgres"
)

// 仅调整独立测试库，避免示例配置的 8 个组名额掩盖发送上限。
func startLoops(t *testing.T, handlers map[string]http.Handler) (*sql.DB, notifyingSite) {
	t.Helper()
	db, _ := schedulerDatabase(t)
	if _, err := db.Exec("UPDATE scheduler.scheduling_groups SET max_concurrency=64; UPDATE scheduler.resource_pools SET capacity=64 WHERE id='scratch-projects'"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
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
	site, err := pg.OpenSite(ctx, db, "scratch", "scratch-discovery")
	if err != nil {
		t.Fatal(err)
	}
	clients := map[string]eh.Client{}
	ids := map[string]string{}
	for id, h := range handlers {
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		clients[srv.URL] = eh.Client{BaseURL: srv.URL, Token: "scheduler-token-123456", HTTP: srv.Client()}
		ids[srv.URL] = id
	}
	wake := make(signalQueue, 1)
	done := make(chan error, 1)
	go func() { done <- dispatch(ctx, core, p, clients, ids, wake) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
	return db, notifyingSite{site, wake}
}

func submitOne(t *testing.T, site api.Site, i int) {
	t.Helper()
	_, err := site.SubmitTask(t.Context(), api.TaskSpec{Submitter: "scratch", WorkKey: fmt.Sprint("task", i), TaskType: string(api.ProjectMetadata), Group: "scratch-discovery", Payload: json.RawMessage(`{"id":1}`), ExpectedValue: 1, EligibleAt: time.Now().UTC().Add(-time.Minute), EstimatedUsage: api.ResourceVector{api.HTTPRequests: 1}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestPullSessionsOnlyIncludesVerifiedNodes(t *testing.T) {
	l := &loops{nodes: map[string]*nodeState{
		"a": {id: "node-a", session: "session-a"},
		"b": {id: "node-b"},
		"c": {},
	}}
	sessions := l.pullSessions()
	if len(sessions) != 1 || sessions["node-a"] != "session-a" {
		t.Fatalf("pull sessions = %#v", sessions)
	}
}

func TestBoundedDispatchDuringSlowReports(t *testing.T) {
	gate := make(chan struct{})
	arrivals := make(chan string, 32)
	handlers := map[string]http.Handler{}
	var lookups, reports atomic.Int32
	for _, id := range []string{"A", "B"} {
		n := &testNode{id: id, slots: new(int64(64))}
		handlers[id] = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case ea.DispatchPath:
				arrivals <- id
				<-gate
			case ea.ReportsPath:
				reports.Add(1)
				<-gate
			case ea.HeartbeatPath:
			default:
				lookups.Add(1)
			}
			n.ServeHTTP(w, r)
		})
	}
	db, site := startLoops(t, handlers)
	defer close(gate)
	for i := 0; i < 20; i++ {
		submitOne(t, site, i)
	}
	counts := map[string]int{}
	timeout := time.After(1500 * time.Millisecond)
	for range maxSending {
		select {
		case id := <-arrivals:
			counts[id]++
		case <-timeout:
			t.Fatal("未能在首个应答前发满", counts)
		}
	}
	if counts["A"] != perNode || counts["B"] != perNode {
		t.Fatal(counts)
	}
	// 持续一个完整对账周期，发送中的 created 记录不能触发查询或封存。
	select {
	case id := <-arrivals:
		t.Fatal("超额派发", id)
	case <-time.After(1050 * time.Millisecond):
	}
	var holds int
	if err := db.QueryRow("SELECT reserved FROM scheduler.resource_pools WHERE id='scratch-projects'").Scan(&holds); err != nil || holds != maxSending || reports.Load() != 2 || lookups.Load() != 0 {
		t.Fatal(holds, reports.Load(), lookups.Load(), err)
	}
}

func TestFinalBeforeDispatchResponse(t *testing.T) {
	n := &testNode{id: "A", slots: new(int64(1))}
	gate := make(chan struct{})
	first := make(chan executor.Run, 1)
	confirmed := make(chan struct{}, 1)
	var sent atomic.Int32
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc := json.NewEncoder(w)
		switch r.URL.Path {
		case ea.DispatchPath:
			if sent.Add(1) == 1 {
				var d api.Dispatch
				if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
					t.Error(err)
					return
				}
				run := executor.Run{TaskID: d.TaskID, AttemptID: d.AttemptID, DispatchID: d.DispatchID, LeaseID: d.LeaseID, SessionID: d.SessionID, TaskType: api.TaskType(d.TaskType), State: executor.RunSucceeded, Sequence: 2}
				run.Result.ActualUsage = api.ResourceVector{api.HTTPRequests: 1}
				first <- run
				<-gate
				run.State = executor.RunAccepted
				run.Sequence = 1
				_ = enc.Encode(run)
				return
			}
		case ea.ReportsPath:
			select {
			case run := <-first:
				_ = enc.Encode([]api.ExecutionReport{run.Report()})
				return
			default:
			}
		case ea.ConfirmPath:
			var ack ea.Confirmation
			if err := json.NewDecoder(r.Body).Decode(&ack); err != nil || ack.Quarantine {
				t.Error(ack, err)
			}
			_ = enc.Encode(ack)
			confirmed <- struct{}{}
			return
		}
		n.ServeHTTP(w, r)
	})
	db, site := startLoops(t, map[string]http.Handler{"A": h})
	submitOne(t, site, 1)
	submitOne(t, site, 2)
	select {
	case <-confirmed:
	case <-time.After(1500 * time.Millisecond):
		close(gate)
		t.Fatal("终态被派发应答阻塞")
	}
	close(gate)
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline); {
		var settled, accepted int
		if err := db.QueryRow("SELECT count(*) FILTER(WHERE status='succeeded'),count(*) FILTER(WHERE status='accepted') FROM scheduler.task_attempts").Scan(&settled, &accepted); err != nil {
			t.Fatal(err)
		}
		if settled == 1 && accepted == 1 && sent.Load() == 2 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("迟到应答覆盖终态或未能继续派发")
}

func TestIdleDispatchLatency(t *testing.T) {
	n := &testNode{id: "A", slots: new(int64(64))}
	arrivals := make(chan time.Time, 32)
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == ea.DispatchPath {
			arrivals <- time.Now()
		}
		n.ServeHTTP(w, r)
	})
	_, site := startLoops(t, map[string]http.Handler{"A": h})
	var gaps []time.Duration
	for i := range 21 {
		start := time.Now()
		submitOne(t, site, i)
		select {
		case at := <-arrivals:
			if i > 0 {
				gaps = append(gaps, at.Sub(start))
			}
		case <-time.After(2 * time.Second):
			t.Fatal("未收到派发")
		}
	}
	slices.Sort(gaps)
	t.Log("空队列提交到接收 P95", gaps[18])
}

// A 接单后丢失应答，对账请求被阻塞期间，B 仍应收到新的派发。
func TestSlowReconciliationDoesNotBlockHealthyNode(t *testing.T) {
	a := &testNode{id: "A", slots: new(int64(1)), loseReply: true}
	b := &testNode{id: "B", slots: new(int64(1))}
	var enableB atomic.Bool
	querying := make(chan struct{}, 1)
	received := make(chan struct{}, 1)
	gate := make(chan struct{})
	db, site := startLoops(t, map[string]http.Handler{
		"A": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case ea.DispatchPath:
				enableB.Store(true)
			case ea.HeartbeatPath, ea.ReportsPath:
			default:
				select {
				case querying <- struct{}{}:
				default:
				}
				<-gate
			}
			a.ServeHTTP(w, r)
		}),
		"B": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !enableB.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			if r.URL.Path == ea.DispatchPath {
				received <- struct{}{}
			}
			b.ServeHTTP(w, r)
		}),
	})
	defer close(gate)
	submitOne(t, site, 1)
	select {
	case <-querying:
	case <-time.After(5 * time.Second):
		t.Fatal("未触发原节点对账")
	}
	submitOne(t, site, 2)
	select {
	case <-received:
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("B 被对账阻塞")
	}
	var held int
	if err := db.QueryRow("SELECT reserved FROM scheduler.resource_pools WHERE id='scratch-projects'").Scan(&held); err != nil || held != 2 {
		t.Fatal(held, err)
	}
}

func TestDispatchStatsWindow(t *testing.T) {
	var c counters
	c.observe("reserve", time.Now().Add(-time.Millisecond))
	c.observe("reserve", time.Now().Add(-2*time.Millisecond))
	c.reserved(4, time.Now().Add(-4*time.Millisecond))
	c.stop("global_limit")
	stages, stops := c.drain()
	c.stop("no_eligible_task")
	next, reasons := c.drain()
	batch, task := stages["reserve_batch"], stages["reserve_task"]
	if batch.Count != 1 || task.Count != 4 || batch.TotalUS != task.TotalUS || task.MaxUS != batch.MaxUS/4 {
		t.Fatal(stages)
	}
	s := stages["reserve"]
	if s.Count != 2 || s.TotalUS < s.MaxUS || s.MaxUS < 2000 || stops["global_limit"] != 1 || len(stops) != 1 || len(next) != 0 || reasons["no_eligible_task"] != 1 {
		t.Fatal(stages, stops, next, reasons)
	}
}

// 两张旧进度报告在确认前已被新序号覆盖。409 只影响各自的确认，
// 不能让下一轮拉取退避。整批读取失败仍须交给循环处理。
func TestReportFailureIsLocal(t *testing.T) {
	db, _ := schedulerDatabase(t)
	p, err := pg.PublishedPolicy(t.Context(), db, 15*time.Second, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	core, err := pg.NewCore(db, p)
	if err != nil {
		t.Fatal(err)
	}
	var confirms atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case ea.ReportsPath:
			if confirms.Load() > 0 {
				w.WriteHeader(503)
				return
			}
			_ = json.NewEncoder(w).Encode([]api.ExecutionReport{{Sequence: 1, State: api.AttemptRunning}, {Sequence: 2, State: api.AttemptSucceeded}})
		case ea.ConfirmPath:
			confirms.Add(1)
			w.WriteHeader(409)
		default:
			t.Error(r.URL.Path)
		}
	}))
	defer srv.Close()
	l := loops{core: core, clients: map[string]eh.Client{srv.URL: {BaseURL: srv.URL, Token: "scheduler-token-123456", HTTP: srv.Client()}}}
	if err = l.reports(t.Context(), srv.URL, "node"); err != nil || confirms.Load() != 2 {
		t.Fatal(err, confirms.Load())
	}
	if err = l.reports(t.Context(), srv.URL, "node"); err == nil {
		t.Fatal("读取失败必须退避")
	}
}

// 同一页混入坏终态和进度。确认被拦住时，两个有效终态都应已提交，且新任务能复用执行位。
func TestBatchReleasesBeforeConfirm(t *testing.T) {
	node := &testNode{id: "A", slots: new(int64(2))}
	gate := make(chan struct{})
	confirmed := make(chan ea.Confirmation, 4)
	var page atomic.Bool
	var dispatched atomic.Int32
	third := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case ea.DispatchPath:
			if dispatched.Add(1) == 3 {
				close(third)
			}
		case ea.ReportsPath:
			node.Lock()
			if len(node.runs) == 2 && page.CompareAndSwap(false, true) {
				reports := []api.ExecutionReport{{State: api.AttemptRunning, Sequence: 1}}
				for _, run := range node.runs {
					run.State = executor.RunSucceeded
					run.Sequence = 2
					run.Result.ActualUsage = api.ResourceVector{api.HTTPRequests: 1}
					reports = append(reports, run.Report())
				}
				node.Unlock()
				reports = append(reports, api.ExecutionReport{Sequence: 1, State: api.AttemptFailed})
				_ = json.NewEncoder(w).Encode(reports)
				return
			}
			node.Unlock()
		case ea.ConfirmPath:
			var ack ea.Confirmation
			if err := json.NewDecoder(r.Body).Decode(&ack); err != nil {
				t.Error(err)
				return
			}
			confirmed <- ack
			<-gate
			_ = json.NewEncoder(w).Encode(ack)
			return
		}
		node.ServeHTTP(w, r)
	})
	db, site := startLoops(t, map[string]http.Handler{"A": handler})
	defer close(gate)
	for i := range 3 {
		submitOne(t, site, i)
	}
	timeout := time.After(4 * time.Second)
	quarantined := 0
	for range 4 {
		select {
		case ack := <-confirmed:
			if ack.Quarantine {
				quarantined++
			}
		case <-timeout:
			t.Fatal("确认被串行阻塞")
		}
	}
	select {
	case <-third:
	case <-timeout:
		t.Fatal("已完成任务未及时释放执行位")
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM scheduler.events WHERE event_type='task_succeeded'").Scan(&n); err != nil || n != 2 || quarantined != 2 {
		t.Fatal(n, quarantined, err)
	}
}
