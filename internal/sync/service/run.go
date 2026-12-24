// Package syncservice 组装 Sync 与 Executor 兼容入口共用的 HTTP 服务和采集进程。
package syncservice

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/postgres"
	"github.com/goplus/rescratch/internal/server"
	"github.com/goplus/rescratch/internal/sync/collect"
	"github.com/goplus/rescratch/internal/sync/http"
	"github.com/goplus/rescratch/internal/sync/upstream"
)

// Run 先检查数据库和权限，再启动监听与轮次执行，退出时等待两者停止。
func Run(ctx context.Context, name string, cfg config.SyncConfig, listen func(string, string) (net.Listener, error)) error {
	server.WarnInsecureHTTP("archive", cfg.Archive.URL)
	gate, err := collect.NewRateGate(cfg.Collection.RequestsPerSecond)
	if err != nil {
		return err
	}
	archiveToken := os.Getenv(cfg.Archive.PublisherTokenEnv)
	scheduleToken := os.Getenv(cfg.Auth.ScheduleTokenEnv)
	readToken := os.Getenv(cfg.Auth.ReaderTokenEnv)
	if archiveToken == "" || archiveToken == scheduleToken || archiveToken == readToken {
		return errors.New("a distinct archive publisher token is required")
	}
	db, err := postgres.Open(cfg.Database, false)
	if err != nil {
		return err
	}
	defer db.Close()
	client := &http.Client{Timeout: 45 * time.Second}
	const maxBytes = 64 << 20
	scratch := upstream.Config{
		Client:   client,
		Gate:     gate,
		Attempts: 3,
		Backoff:  time.Second,
		MaxBytes: maxBytes,
		Endpoints: upstream.Endpoints{
			Metadata:  "https://api.scratch.mit.edu/projects",
			Project:   "https://projects.scratch.mit.edu",
			Asset:     "https://assets.scratch.mit.edu/internalapi/asset",
			Backup:    "https://cdn.assets.scratch.mit.edu/internalapi/asset",
			Thumbnail: "https://uploads.scratch.mit.edu/get_image/project",
		},
	}
	if cfg.Scratch.FixtureURL != "" {
		scratch.Endpoints = scratch.Endpoints.ForFixture(cfg.Scratch.FixtureURL)
	} else {
		// 固定 User-Agent，避免退化为 Go 默认的 Go-http-client/1.1。
		scratch.UserAgent = "rescratch"
	}
	service := synchttp.Service{
		DB:          db,
		MaxProjects: cfg.Collection.MaxProjectsPerRun,
		Workers:     cfg.Collection.Workers,
		RPS:         cfg.Collection.RequestsPerSecond,
	}
	h, err := synchttp.NewHandler(service, scheduleToken, readToken)
	if err != nil {
		return err
	}
	archiveClient := *client
	if cfg.Executor != nil {
		archiveClient.Transport = collect.ArchiveTransport{Base: http.DefaultTransport}
	}
	archive := archiveapi.RepositoryClient{
		Client:         &archiveClient,
		BaseURL:        cfg.Archive.URL,
		Token:          archiveToken,
		MaxObjectBytes: maxBytes,
	}
	worker := collect.NewWorker(db, scratch, archive, archiveapi.Client{Repository: archive}, 5*time.Minute)
	worker.Checkers = cfg.Collection.MetadataWorkers
	worker.ProjectBudget, worker.AssetWorkers = cfg.Collection.ProjectTimeBudget, cfg.Collection.AssetWorkers
	if cfg.Executor != nil {
		worker.ApplyExecutorLimits(worker.ProjectBudget, worker.AssetWorkers)
		return runExecutor(ctx, cfg, service, worker, h, listen, scheduleToken, readToken)
	}
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	_, err = db.ExecContext(check, `SELECT r.run_id, r.worker_count, r.worker_count_previous,
 t.receipt_json, t.retry_after, t.phase_updated_at, t.last_failure_reason,t.stage_stats,t.retry_since,t.related_collection
 FROM sync.collection_runs r JOIN sync.collection_run_results t USING(run_id) LIMIT 0`)
	if err == nil {
		_, err = db.ExecContext(check, `SELECT submission_id, requested_by, client_request_id, status, run_id,
 attempt_count, started_at, updated_at, error_code, sent, prior_uncertain, deadline_at
 FROM sync.schedule_submissions LIMIT 0`)
	}
	cancel()
	if err != nil {
		return errors.New(name + " database schema or permissions unavailable")
	}
	listener, err := listen("tcp", cfg.Server.Listen)
	if err != nil {
		return err
	}
	slog.Info(name+" listening", "listen", listener.Addr().String(), "archive_url", cfg.Archive.URL)
	httpServer := server.NewHTTPServer(cfg.Server.Listen, h)
	// 兼容原采集服务提交批量 ID 时的请求读取时限。
	httpServer.ReadTimeout = 20 * time.Second
	closed := make(chan error, 1)
	go func() { closed <- httpServer.Serve(listener) }()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	worked := make(chan struct{})
	go func() { defer close(worked); service.ServeWorker(ctx, worker) }()
	select {
	case <-ctx.Done():
	case err = <-closed:
	}
	stop()
	cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if shutdownErr := httpServer.Shutdown(cleanup); shutdownErr != nil {
		_ = httpServer.Close()
		return shutdownErr
	}
	select {
	case <-worked:
	case <-cleanup.Done():
		return cleanup.Err()
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
