package service

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	executorapi "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	executorhttp "github.com/goplus/rescratch/internal/executor/http"
	schedulerhttp "github.com/goplus/rescratch/internal/scheduler/http"
	pg "github.com/goplus/rescratch/internal/scheduler/postgres"
	"github.com/goplus/rescratch/internal/scheduler/siteconfig"
)

func TestExecutorPullAndReplay(t *testing.T) {
	for name, payload := range map[string]string{"legacy": `{"ProjectIDs":[42]}`, "single": `{"project_id":42}`} {
		t.Run(name, func(t *testing.T) { testExecutorPullAndReplay(t, payload) })
	}
}
func testExecutorPullAndReplay(t *testing.T, payload string) {
	cfg, db, _ := executorServiceFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	sc, err := config.LoadScheduler("../../../config/scheduler.example.yaml")
	check(err)
	spec := siteconfig.FromConfig(sc)
	check(pg.Bootstrap(ctx, db, spec))
	check(pg.ApplySiteConfig(ctx, db, spec))
	policy, err := pg.PolicyFromConfig(sc, 30*time.Minute)
	check(err)
	core, err := pg.NewCore(db, policy)
	check(err)
	check(core.Takeover(ctx))
	site, err := pg.OpenSite(ctx, db, "scratch", "scratch-discovery")
	check(err)
	ref, err := site.SubmitTask(ctx, api.TaskSpec{Submitter: "scratch", Group: "scratch-discovery", TaskType: string(api.ProjectMetadata), WorkKey: "pull-test", ExpectedValue: 10, Payload: json.RawMessage(payload), EligibleAt: time.Now().Add(-time.Minute)})
	check(err)
	n, err := core.RefillReady(ctx, 1, 2, 2, 2)
	check(err)
	if n != 1 {
		t.Fatal(n)
	}
	const token = "executor-test-token-123"
	routes, err := schedulerhttp.NewHandlerWithExecutor(site, "discovery-test-token", schedulerhttp.ExecutorPullConfig{Puller: core, Tokens: map[string]string{token: cfg.Executor.ID}}, core)
	check(err)
	var pulls, pushes, executed atomic.Int32
	var firstKey string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 两个接口都在事务提交后丢弃首个响应。
		if r.URL.Path == api.ExecutorPullPath {
			switch pulls.Add(1) {
			case 1:
				firstKey = r.Header.Get("Idempotency-Key")
				routes.ServeHTTP(httptest.NewRecorder(), r)
				w.WriteHeader(503)
				return
			case 2:
				if firstKey == "" || firstKey != r.Header.Get("Idempotency-Key") {
					t.Error("重试时更换了领取编号")
				}
			}
		} else if pushes.Add(1) == 1 {
			routes.ServeHTTP(httptest.NewRecorder(), r)
			w.WriteHeader(503)
			return
		}
		routes.ServeHTTP(w, r)
	}))
	defer srv.Close()
	store := &executor.PostgresStore{DB: db, ExecutorID: cfg.Executor.ID}
	engine := &executor.Runtime{Store: store, Handlers: handler.Registry(handler.Operations{Metadata: func(context.Context, handler.ProjectMetadataPayload, executor.Progress) (executor.Result, error) {
		executed.Add(1)
		return executor.Result{ResultRef: "batch/42"}, nil
	}})}
	h, err := executorhttp.NewHandler(ctx, executorhttp.Service{Runtime: engine, Workers: 1, ScheduleToken: token, PullOnly: true})
	check(err)
	req := httptest.NewRequest("POST", executorapi.DispatchPath, nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 404 {
		t.Fatal(rec.Code)
	}
	client := newPullClient(srv.URL+"/", token)
	var wg sync.WaitGroup
	wg.Go(func() { client.pull(ctx, h, 1) })
	wg.Go(func() { client.push(ctx, store) })
	defer func() { cancel(); wg.Wait(); check(h.Shutdown(t.Context())) }()
	for {
		var sent bool
		check(db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM sync.collection_runs WHERE task_id=$1 AND report_status='sent')", ref.TaskID).Scan(&sent))
		if sent {
			break
		}
		if !pause(ctx, 50*time.Millisecond) {
			t.Fatalf("未完成结算，领取 %d 次，执行 %d 次，回报 %d 次", pulls.Load(), executed.Load(), pushes.Load())
		}
	}
	task, err := site.GetTask(ctx, ref.TaskID)
	check(err)
	if task.Status != "succeeded" || task.ResultRef != "batch/42" || executed.Load() != 1 || pushes.Load() != 2 {
		t.Fatal(task, executed.Load(), pushes.Load())
	}
}

// 错接旧版 Core 时停止取单，避免后续任务也陷入等待租约过期的状态。
func TestRunExecutorStopsOnMissingPullIdentity(t *testing.T) {
	cfg, db, worker := executorServiceFixture(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request api.PullRequest
		if r.URL.Path != api.ExecutorPullPath || json.NewDecoder(r.Body).Decode(&request) != nil || request.MaxItems != cfg.Collection.Workers || request.WaitMS == 0 {
			t.Error("未按本机空闲执行位长轮询")
		}
		json.NewEncoder(w).Encode(api.PullResponse{Items: []api.PullItem{{ItemID: "legacy"}}})
	}))
	defer srv.Close()
	cfg.Executor.SchedulerURL = srv.URL
	cfg.Server.Listen = "127.0.0.1:0"
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := runExecutor(ctx, cfg, db, worker, net.Listen, "scheduler-test-token", "reader-test-token")
	if err == nil || !strings.Contains(err.Error(), "缺少派发或尝试编号") {
		t.Fatal(err)
	}
}
