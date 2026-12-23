package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/postgres"
	"github.com/goplus/rescratch/internal/server"
	"github.com/goplus/rescratch/internal/sync/collect"
	"github.com/goplus/rescratch/internal/sync/http"
	"github.com/goplus/rescratch/internal/sync/upstream"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], net.Listen); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		slog.Error("Executor stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, listen func(string, string) (net.Listener, error)) error {
	cfg, err := server.Config("rescratch-executor", args, config.LoadExecutor)
	if err != nil {
		return err
	}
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
	scratch := upstream.Config{Client: client, Gate: gate, Attempts: 3, Backoff: time.Second, MaxBytes: maxBytes,
		Endpoints: upstream.Endpoints{Metadata: "https://api.scratch.mit.edu/projects", Project: "https://projects.scratch.mit.edu", Asset: "https://assets.scratch.mit.edu/internalapi/asset",
			Backup: "https://cdn.assets.scratch.mit.edu/internalapi/asset", Thumbnail: "https://uploads.scratch.mit.edu/get_image/project"}}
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
	archive := archiveapi.RepositoryClient{Client: client, BaseURL: cfg.Archive.URL, Token: archiveToken, MaxObjectBytes: maxBytes}
	worker := collect.NewWorker(db, scratch, archive, archiveapi.Client{Repository: archive}, 5*time.Minute)
	worker.ProjectBudget = cfg.Collection.ProjectTimeBudget
	worker.Checkers = cfg.Collection.MetadataWorkers
	worker.AssetWorkers = cfg.Collection.AssetWorkers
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
		return errors.New("Executor database schema or permissions unavailable")
	}
	listener, err := listen("tcp", cfg.Server.Listen)
	if err != nil {
		return err
	}
	slog.Info("Executor listening", "listen", listener.Addr().String(), "archive_url", cfg.Archive.URL)
	server := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second, WriteTimeout: 30 * time.Second}
	closed := make(chan error, 1)
	go func() { closed <- server.Serve(listener) }()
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
	if shutdownErr := server.Shutdown(cleanup); shutdownErr != nil {
		_ = server.Close()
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
