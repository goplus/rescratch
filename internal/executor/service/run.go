// Package service assembles the sole Executor process and its injected collectors.
package service

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/executor/collect"
	"github.com/goplus/rescratch/internal/executor/upstream"
	"github.com/goplus/rescratch/internal/server"
)

func Run(ctx context.Context, cfg Config, listen func(string, string) (net.Listener, error)) error {
	if cfg.Executor == nil {
		return errors.New("executor configuration is required")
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
	db, err := cfg.OpenDatabase()
	if err != nil {
		return err
	}
	defer db.Close()
	client := &http.Client{Timeout: 45 * time.Second}
	const maxBytes = 64 << 20
	scratch := upstream.Config{Client: client, Gate: gate, Attempts: 3, Backoff: time.Second, MaxBytes: maxBytes, Endpoints: upstream.Endpoints{Metadata: "https://api.scratch.mit.edu/projects", Project: "https://projects.scratch.mit.edu", Asset: "https://assets.scratch.mit.edu/internalapi/asset", Backup: "https://cdn.assets.scratch.mit.edu/internalapi/asset", Thumbnail: "https://uploads.scratch.mit.edu/get_image/project"}}
	if cfg.Scratch.FixtureURL != "" {
		scratch.Endpoints = scratch.Endpoints.ForFixture(cfg.Scratch.FixtureURL)
	} else {
		scratch.UserAgent = "rescratch"
	}
	archiveClient := *client
	archiveClient.Transport = collect.ArchiveTransport{Base: http.DefaultTransport}
	archive := archiveapi.RepositoryClient{Client: &archiveClient, BaseURL: cfg.Archive.URL, Token: archiveToken, MaxObjectBytes: maxBytes}
	worker := collect.NewWorker(db, scratch, archive, archiveapi.Client{Repository: archive}, 5*time.Minute)
	worker.Checkers = cfg.Collection.MetadataWorkers
	worker.DirectUploadMinBytes = cfg.Collection.DirectUploadMinBytes
	worker.AssetBufferBytes = cfg.Collection.AssetBufferBytes
	worker.AssetCheckWorkers = cfg.Collection.AssetCheckWorkers
	worker.AssetUploadWorkers = cfg.Collection.AssetUploadWorkers
	worker.ApplyExecutorLimits(cfg.Collection.ProjectTimeBudget, cfg.Collection.AssetWorkers)
	return runExecutor(ctx, cfg, db, worker, listen, scheduleToken, readToken)
}
