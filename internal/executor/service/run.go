// Package service assembles the sole Executor process and its injected collectors.
package service

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/executor/collect"
	"github.com/goplus/rescratch/internal/executor/hplb"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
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
	scratchClient, archiveClient, directClient, err := newSDKClients(cfg)
	if err != nil {
		return err
	}
	const maxBytes = 64 << 20
	scratch := scratch.Config{Client: scratchClient, Gate: gate, Attempts: 3, Backoff: time.Second, MaxBytes: maxBytes, Endpoints: scratch.Endpoints{Metadata: "https://api.scratch.mit.edu/projects", Project: "https://projects.scratch.mit.edu", Asset: "https://assets.scratch.mit.edu/internalapi/asset", Backup: "https://cdn.assets.scratch.mit.edu/internalapi/asset", Thumbnail: "https://uploads.scratch.mit.edu/get_image/project"}}
	if cfg.Scratch.FixtureURL != "" {
		scratch.Endpoints = scratch.Endpoints.ForFixture(cfg.Scratch.FixtureURL)
	} else {
		scratch.UserAgent = "rescratch"
	}
	archive := archiveapi.RepositoryClient{Client: archiveClient, BaseURL: cfg.Archive.URL, Token: archiveToken, MaxObjectBytes: maxBytes}
	worker := collect.NewWorker(db, scratch, archive, archiveapi.Client{Repository: archive}, 5*time.Minute)
	worker.SetDirectHTTPClient(directClient)
	worker.Checkers = cfg.Collection.MetadataWorkers
	worker.DirectUploadMinBytes = cfg.Collection.DirectUploadMinBytes
	worker.AssetBufferBytes = cfg.Collection.AssetBufferBytes
	worker.AssetCheckWorkers = cfg.Collection.AssetCheckWorkers
	worker.AssetUploadWorkers = cfg.Collection.AssetUploadWorkers
	worker.ApplyExecutorLimits(cfg.Collection.ProjectTimeBudget, cfg.Collection.AssetWorkers)
	return runExecutor(ctx, cfg, db, worker, listen, scheduleToken, readToken)
}

func newSDKClients(cfg Config) (*http.Client, *http.Client, *http.Client, error) {
	if cfg.Executor == nil || cfg.Executor.RxBytesPerSec <= 0 || cfg.Executor.TxBytesPerSec <= 0 {
		return nil, nil, nil, errors.New("positive Executor bandwidth limits are required")
	}
	maxInFlight, classLimits := hplbConcurrency(cfg.Collection)
	// HPLB currently uses one aggregate payload bucket. The lower advertised
	// direction is the safe process-wide ceiling for both upload and download.
	globalRate := min(cfg.Executor.RxBytesPerSec, cfg.Executor.TxBytesPerSec)
	requestRate := max(1, globalRate/int64(maxInFlight))
	limiter, err := hplb.NewTransport(http.DefaultTransport, hplb.Config{
		MaxInFlight:    maxInFlight,
		GlobalRateBPS:  globalRate,
		DefaultRateBPS: requestRate,
		Classes:        classLimits,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("configure HPLB: %w", err)
	}
	scratchTransport := hplb.ClassTransport{Base: limiter, Class: hplb.ClassScratch}
	archiveTransport := collect.ArchiveTransport{Base: hplb.ClassTransport{Base: limiter, Class: hplb.ClassArchive}}
	scratch := &http.Client{Timeout: 45 * time.Second, Transport: scratchTransport}
	archive := &http.Client{Timeout: 45 * time.Second, Transport: archiveTransport}
	direct := &http.Client{Timeout: 2 * time.Minute, Transport: archiveTransport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return scratch, archive, direct, nil
}

func hplbConcurrency(c Collection) (int, map[hplb.Class]hplb.ClassConfig) {
	workers := max(1, c.Workers)
	metadata := max(1, c.MetadataWorkers)
	assets := max(1, c.AssetWorkers)
	checks := c.AssetCheckWorkers
	if checks <= 0 {
		checks = assets
	}
	uploads := c.AssetUploadWorkers
	if uploads <= 0 {
		uploads = assets
	}
	scratch := workers + metadata + assets + checks
	archive := workers + uploads
	return scratch + archive, map[hplb.Class]hplb.ClassConfig{
		hplb.ClassScratch: {MaxInFlight: scratch},
		hplb.ClassArchive: {MaxInFlight: archive},
	}
}
