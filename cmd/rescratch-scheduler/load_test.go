package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	ea "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
	eh "github.com/goplus/rescratch/internal/executor/http"
	pg "github.com/goplus/rescratch/internal/scheduler/postgres"
)

// 通过 LOAD186=5m 显式启用。固定任务耗时 1 秒、应答耗时 25 毫秒，
// 按 2:1 补入首扫和复访，保持约 150 张候选任务。统计接收时间而非提交预留时间。
func TestLoad186(t *testing.T) {
	duration, err := time.ParseDuration(os.Getenv("LOAD186"))
	if os.Getenv("LOAD186") == "" {
		t.Skip("未启用持续压测")
	}
	if err != nil || duration <= 0 {
		t.Fatal("LOAD186 需要正时长")
	}
	db, _ := schedulerDatabase(t)
	_, err = db.Exec("UPDATE scheduler.scheduling_groups SET max_concurrency=64; UPDATE scheduler.resource_pools SET capacity=64 WHERE id='scratch-projects'")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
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
	n := &testNode{id: "A", slots: new(int64(64))}
	var mu sync.Mutex
	var times []time.Time
	type pending struct {
		at  time.Time
		run executor.Run
	}
	runs := map[string]pending{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc := json.NewEncoder(w)
		switch r.URL.Path {
		case ea.DispatchPath:
			var d api.Dispatch
			if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
				t.Error(err)
				return
			}
			run := executor.Run{TaskID: d.TaskID, AttemptID: d.AttemptID, DispatchID: d.DispatchID, LeaseID: d.LeaseID, SessionID: d.SessionID, TaskType: api.TaskType(d.TaskType), State: executor.RunAccepted, Sequence: 1}
			mu.Lock()
			now := time.Now()
			times = append(times, now)
			runs[d.DispatchID] = pending{now, run}
			mu.Unlock()
			time.Sleep(25 * time.Millisecond)
			_ = enc.Encode(run)
		case ea.ReportsPath:
			mu.Lock()
			defer mu.Unlock()
			var reports []api.ExecutionReport
			for _, v := range runs {
				if time.Since(v.at) >= time.Second {
					x := v.run
					x.State = executor.RunSucceeded
					x.Sequence++
					x.Result.ActualUsage = api.ResourceVector{api.HTTPRequests: 1}
					reports = append(reports, x.Report())
				}
			}
			_ = enc.Encode(reports)
		case ea.ConfirmPath:
			var ack ea.Confirmation
			if err := json.NewDecoder(r.Body).Decode(&ack); err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			delete(runs, ack.DispatchID)
			mu.Unlock()
			_ = enc.Encode(ack)
		default:
			n.ServeHTTP(w, r)
		}
	}))
	defer srv.Close()
	i := 0
	fill := func() {
		for {
			mu.Lock()
			count := len(times)
			mu.Unlock()
			if i-count >= 150 {
				return
			}
			g := "scratch-discovery"
			if i%3 == 2 {
				g = "scratch-refresh"
			}
			_, err := site.SubmitTask(ctx, api.TaskSpec{Submitter: "scratch", WorkKey: fmt.Sprint("bench", i), TaskType: string(api.ProjectMetadata), Group: g, Payload: json.RawMessage(`{"id":1}`), ExpectedValue: 1, EligibleAt: time.Now().UTC().Add(-time.Minute), EstimatedUsage: api.ResourceVector{api.HTTPRequests: 1}})
			if err != nil {
				t.Fatal(err)
			}
			i++
		}
	}
	fill()
	start := time.Now()
	done := make(chan error, 1)
	go func() {
		done <- dispatch(ctx, core, p, map[string]eh.Client{srv.URL: {BaseURL: srv.URL, Token: "scheduler-token-123456", HTTP: srv.Client()}}, map[string]string{srv.URL: "A"}, make(signalQueue, 1))
	}()
	for time.Since(start) < duration {
		time.Sleep(100 * time.Millisecond)
		fill()
	}
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	var gaps []time.Duration
	var busy time.Duration
	for j, at := range times {
		if j > 0 {
			gaps = append(gaps, at.Sub(times[j-1]))
		}
		busy += min(time.Second, start.Add(duration).Sub(at))
	}
	slices.Sort(gaps)
	if len(gaps) == 0 {
		t.Fatal("no dispatches")
	}
	t.Log("接收数、每秒派发、间隔 P50/P95、执行位利用率", len(times), float64(len(times))/duration.Seconds(), gaps[len(gaps)/2], gaps[len(gaps)*95/100], busy.Seconds()/duration.Seconds()/64)
	rows, err := db.Query("select group_id,status,count(*) from scheduler.tasks group by 1,2")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var g, s string
		var c int
		if err := rows.Scan(&g, &s, &c); err != nil {
			t.Fatal(err)
		}
		t.Log(g, s, c)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}
