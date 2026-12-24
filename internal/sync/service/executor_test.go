package syncservice

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"

	"testing"
	"time"

	"github.com/goplus/rescratch/config"
	executorapi "github.com/goplus/rescratch/internal/executor"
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
	started := make(chan struct{})
	listen := func(network, address string) (net.Listener, error) {
		l, err := net.Listen(network, address)
		if err == nil {
			close(started)
			go func() { <-started; time.Sleep(20 * time.Millisecond); cancel() }()
		}
		return l, err
	}
	err := runExecutor(ctx, cfg, service, worker, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), listen, "schedule-token-123456", "reader-token-123456")
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var n int
	if err := service.DB.QueryRowContext(t.Context(), `SELECT count(*) FROM sync.collection_runs WHERE executor_id='test-node'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	_ = executorapi.ErrBusy
}
