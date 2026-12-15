package main

import (
	"context"
	"database/sql"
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
	api "github.com/goplus/rescratch/api/sync"
	"github.com/goplus/rescratch/internal/server"
	"github.com/goplus/rescratch/internal/sync/collect"
	"github.com/goplus/rescratch/internal/sync/http"
	"github.com/goplus/rescratch/internal/sync/upstream"
	_ "github.com/lib/pq"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, flag.CommandLine, os.Args[1:], net.Listen); err != nil {
		slog.Error("Sync stopped", "error", err)
		os.Exit(1)
	}
}
func run(ctx context.Context, flags *flag.FlagSet, args []string, listen func(string, string) (net.Listener, error)) error {
	addr := flags.String("listen", "127.0.0.1:8091", "private loopback address (TLS terminates at the gateway)")
	gitURL := flags.String("git-url", "", "private Git Server HTTP or HTTPS URL")
	fixture := flags.String("scratch-fixture-url", "", "local HTTPS origin serving recorded Scratch responses")
	workers := flags.Int("workers", 2, "concurrent collectors")
	metadataWorkers := flags.Int("metadata-workers", 2, "concurrent metadata checks")
	assetWorkers := flags.Int("asset-workers", 8, "shared asset download concurrency per run")
	rps := flags.Float64("rps", 1, "maximum total Scratch requests per second")
	maxProjects := flags.Int("max-projects", 1000, "maximum IDs per submitted run")
	budget := flags.Duration("project-time-budget", 0, "per-project budget covering checking through publishing; 0 disables (e.g. 30m)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected command arguments")
	}
	host, _, err := net.SplitHostPort(*addr)
	if err != nil || (host != "localhost" && !net.ParseIP(host).IsLoopback()) {
		return errors.New("Sync HTTP must listen on loopback behind a TLS proxy")
	}
	if *workers < 1 || *workers > 64 {
		return errors.New("invalid worker count")
	}
	if *metadataWorkers < 1 || *metadataWorkers > 64 || *assetWorkers < 1 || *assetWorkers > 64 {
		return errors.New("invalid metadata or asset worker count")
	}
	if *budget < 0 {
		return errors.New("invalid project time budget")
	}
	gate, err := collect.NewRateGate(*rps)
	if err != nil {
		return err
	}
	if _, err := api.ServiceURL(*gitURL); err != nil {
		return errors.New("-git-url must be the private Git Server HTTP or HTTPS URL")
	}
	server.WarnInsecureHTTP("git", *gitURL)
	gitToken, scheduleToken, readToken := os.Getenv("RESCRATCH_STORAGE_TOKEN"), os.Getenv("RESCRATCH_SCHEDULE_TOKEN"), os.Getenv("RESCRATCH_SYNC_READ_TOKEN")
	if gitToken == "" || gitToken == scheduleToken || gitToken == readToken {
		return errors.New("a distinct Git Server service token is required")
	}
	dsn := os.Getenv("RESCRATCH_SYNC_DATABASE_URL")
	if dsn == "" {
		return errors.New("RESCRATCH_SYNC_DATABASE_URL is required")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return errors.New("invalid Sync database configuration")
	}
	defer db.Close()
	// 素材 Worker 也写请求审计，连接池按三段并发之和留出余量。
	db.SetMaxOpenConns(*workers + *metadataWorkers + *assetWorkers + 8)
	client := &http.Client{Timeout: 45 * time.Second}
	const maxBytes = 64 << 20
	scratch := upstream.Config{Client: client, Gate: gate, Attempts: 3, Backoff: time.Second, MaxBytes: maxBytes,
		Endpoints: upstream.Endpoints{Metadata: "https://api.scratch.mit.edu/projects", Project: "https://projects.scratch.mit.edu", Asset: "https://assets.scratch.mit.edu/internalapi/asset",
			Backup: "https://cdn.assets.scratch.mit.edu/internalapi/asset", Thumbnail: "https://uploads.scratch.mit.edu/get_image/project"}}
	if *fixture != "" {
		u, err := api.ServiceURL(*fixture)
		if err != nil || u.Scheme != "https" || (u.Hostname() != "localhost" && !net.ParseIP(u.Hostname()).IsLoopback()) {
			return errors.New("Scratch fixture must be a loopback HTTPS origin")
		}
		scratch.Endpoints = scratch.Endpoints.ForFixture(*fixture)
	} else {
		// 固定 User-Agent，避免退化为 Go 默认的 Go-http-client/1.1。
		scratch.UserAgent = "rescratch"
	}
	service := synchttp.Service{DB: db, MaxProjects: *maxProjects, Workers: *workers, RPS: *rps}
	h, err := synchttp.NewHandler(service, scheduleToken, readToken)
	if err != nil {
		return err
	}
	archive := archiveapi.RepositoryClient{Client: client, BaseURL: *gitURL, Token: gitToken, MaxObjectBytes: maxBytes}
	worker := collect.NewWorker(db, scratch, archive, archiveapi.Client{Repository: archive}, 5*time.Minute)
	worker.ProjectBudget = *budget
	worker.Checkers = *metadataWorkers
	worker.AssetWorkers = *assetWorkers
	check, cancel := context.WithTimeout(ctx, 5*time.Second)
	_, err = db.ExecContext(check, `SELECT r.run_id, r.worker_count, r.worker_count_previous,
 t.receipt_json, t.retry_after, t.phase_updated_at, t.last_failure_reason,t.stage_stats,t.retry_since
 FROM sync.collection_runs r JOIN sync.collection_run_results t USING(run_id) LIMIT 0`)
	if err == nil {
		_, err = db.ExecContext(check, `SELECT submission_id, requested_by, client_request_id, status, run_id,
 attempt_count, started_at, updated_at, error_code, sent, prior_uncertain, deadline_at
 FROM sync.schedule_submissions LIMIT 0`)
	}
	cancel()
	if err != nil {
		return errors.New("Sync database schema or permissions unavailable")
	}
	listener, err := listen("tcp", *addr)
	if err != nil {
		return err
	}
	slog.Info("Sync listening", "listen", listener.Addr().String(), "git-url", *gitURL)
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
