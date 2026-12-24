package syncservice

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"

	"testing"
	"time"

	api "github.com/goplus/rescratch/api/executor"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/sync/collect"
	synchttp "github.com/goplus/rescratch/internal/sync/http"
	"github.com/goplus/rescratch/internal/sync/upstream"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func executorServiceFixture(t *testing.T) (config.ExecutorConfig, synchttp.Service, *collect.Worker) {
	t.Helper()
	db := testpostgres.New(t, "../../../migrations")
	cfg := config.DefaultExecutor()
	cfg.Executor = &config.ExecutorNode{ID: "test-node", RxBytesPerSec: 1000, TxBytesPerSec: 1000}
	cfg.Collection.Workers = 1
	cfg.Database.MaxOpenConns = 20
	return cfg, synchttp.Service{DB: db, Workers: 1, RPS: 1, MaxProjects: 10}, collect.NewWorker(db, upstream.Config{Client: &http.Client{Timeout: time.Second}, Attempts: 1, MaxBytes: 1024, Endpoints: upstream.Endpoints{Metadata: "https://localhost", Project: "https://localhost", Asset: "https://localhost", Backup: "https://localhost", Thumbnail: "https://localhost"}}, nil, nil, time.Minute)
}

func TestRunExecutorRejectsActiveSyncRun(t *testing.T) {
	cfg, service, worker := executorServiceFixture(t)
	if _, err := service.DB.ExecContext(t.Context(), `INSERT INTO sync.collection_runs
		(run_id,config_path,config_sha256,configured_project_count,status,started_at,requested_rps,worker_count)
		VALUES (gen_random_uuid(),'test',repeat('0',64),1,'running',now(),1,1)`); err != nil {
		t.Fatal(err)
	}
	err := runExecutor(t.Context(), cfg, service, worker, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), net.Listen, "schedule-token-123456", "reader-token-123456")
	if err == nil || !strings.Contains(err.Error(), "finish active Sync run") {
		t.Fatal(err)
	}
}

func TestRunExecutorStartsAndStopsWithoutPendingRuns(t *testing.T) {
	cfg, service, worker := executorServiceFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg.Server.Listen = "127.0.0.1:0"
	started := make(chan string, 1)
	listen := func(network, address string) (net.Listener, error) {
		l, err := net.Listen(network, address)
		if err == nil {
			started <- "http://" + l.Addr().String()
		}
		return l, err
	}
	done := make(chan error, 1)
	go func() {
		done <- runExecutor(ctx, cfg, service, worker, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }), listen, "schedule-token-123456", "reader-token-123456")
	}()
	var base string
	select {
	case base = <-started:
	case err := <-done:
		t.Fatal(err)
	case <-time.After(5 * time.Second):
		t.Fatal("未启动监听")
	}
	client := http.Client{Timeout: 3 * time.Second}
	for _, tc := range []struct {
		method, path string
		want         int
	}{{"GET", "/internal/v1/sync/runs", 204}, {"POST", "/internal/v1/sync/runs", 405}, {"GET", api.ReportsPath, 200}} {
		req, err := http.NewRequestWithContext(ctx, tc.method, base+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer schedule-token-123456")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want || tc.want != 200 && resp.Header.Get("Deprecation") == "" {
			t.Fatal(tc, resp.StatusCode)
		}
	}
	cancel()
	if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestExecutorStartupErrors(t *testing.T) {
	cfg, service, worker := executorServiceFixture(t)
	fail := errors.New("监听失败")
	listen := func(string, string) (net.Listener, error) { return nil, fail }
	for _, token := range []string{"bad", "schedule-token-123456"} {
		err := runExecutor(t.Context(), cfg, service, worker, nil, listen, token, "reader-token-123456")
		if err == nil || errors.Is(err, fail) != (token != "bad") {
			t.Fatal(err)
		}
	}
	if err := service.DB.Close(); err != nil {
		t.Fatal(err)
	}
	if err := runExecutor(t.Context(), cfg, service, worker, nil, listen, "schedule-token-123456", "reader-token-123456"); err == nil || !strings.Contains(err.Error(), "schema") {
		t.Fatal(err)
	}
}
