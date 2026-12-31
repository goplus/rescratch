package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	schedulerclient "github.com/goplus/rescratch/api/scheduler/client"
	"github.com/goplus/rescratch/config"
	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/discovery/coreclient"
	"github.com/goplus/rescratch/internal/discovery/history"
	store "github.com/goplus/rescratch/internal/discovery/postgres"
	executorhttp "github.com/goplus/rescratch/internal/executor/http"
	"github.com/goplus/rescratch/internal/postgres"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("rescratch-discovery", flag.ContinueOnError)
	path := flags.String("config", "", "discovery YAML configuration")
	incremental := flags.Bool("incremental-estimates", false, "use incremental discovery statistics")
	checkpoint := flags.Bool("checkpoints", false, "use the #210 scheduler site protocol")
	rescan := flags.Duration("rescan-interval", 180*24*time.Hour, "interval between scans of a completed range")
	growth := flags.String("daily-growth", "0,0,0", "daily growth thresholds for views,loves,favorites (0 disables)")
	once := flags.Bool("once", false, "reconcile and process one iteration")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *path == "" {
		return errors.New("-config is required; positional arguments are not accepted")
	}
	cfg, err := config.LoadDiscovery(*path)
	if err != nil {
		return err
	}
	db, err := postgres.Open(cfg.Database, false)
	if err != nil {
		return err
	}
	defer db.Close()
	repo := &store.Store{DB: db}
	timings := store.NewTimings(db)
	defer timings.Close()
	repo.Timing = timings
	httpClient := &http.Client{Timeout: 30 * time.Second}
	siteToken := os.Getenv(cfg.Scheduler.TokenEnv)
	site, err := schedulerclient.NewClient(cfg.Scheduler.URL, siteToken, httpClient)
	if err != nil {
		return fmt.Errorf("scheduler.url or %s: %w", cfg.Scheduler.TokenEnv, err)
	}
	if siteToken == os.Getenv(cfg.Executor.TokenEnv) || siteToken == os.Getenv(cfg.Archive.TokenEnv) {
		return errors.New("scheduler site and read tokens must be distinct")
	}
	if *checkpoint {
		if *incremental {
			return errors.New("checkpoint mode does not use incremental estimates")
		}
		return runPlanner(ctx, repo, site, cfg.Discovery, *once, *rescan, *growth, out)
	}
	if _, err = site.GetUsageDefaults(ctx, string(d.TaskMetadata)); err != nil {
		return fmt.Errorf("scheduler is not configured or unavailable: %w", err)
	}
	executor := executorhttp.Client{BaseURL: cfg.Executor.URL, Token: os.Getenv(cfg.Executor.TokenEnv), HTTP: httpClient}
	if err := executor.Validate(); err != nil {
		return fmt.Errorf("executor result client: %w", err)
	}
	archive := archiveapi.Client{Repository: archiveapi.RepositoryClient{BaseURL: cfg.Archive.URL, Token: os.Getenv(cfg.Archive.TokenEnv), Client: httpClient}}
	archiveToken := os.Getenv(cfg.Archive.TokenEnv)
	if archiveToken == "" || strings.ContainsAny(archiveToken, " \r\n\t") {
		return fmt.Errorf("archive read token %s must be set and contain no whitespace", cfg.Archive.TokenEnv)
	}
	archiveURL, err := url.Parse(cfg.Archive.URL)
	if err != nil {
		return fmt.Errorf("archive URL: %w", err)
	}
	archiveHTTP := &http.Client{Timeout: 30 * time.Second, Transport: bearerTransport{base: httpClient.Transport, token: archiveToken, host: archiveURL.Host}}
	historyClient := history.Client{BaseURL: cfg.Archive.URL, HTTP: archiveHTTP}
	archiveReader := history.ArchiveReader{Client: archive}
	repo.History = historyClient
	repo.CurrentArchive = archiveReader.CurrentArchive
	repo.CurrentArchives = archiveReader.CurrentArchives
	works := archiveapi.WorkClient{RepositoryClient: archive.Repository}
	repo.VerifyReferences = func(ctx context.Context, refs []store.AssetReference, assetName d.AssetMD5Ext, _ d.ReceiptRef) (map[store.AssetReference]bool, error) {
		out := make(map[store.AssetReference]bool, len(refs))
		for _, ref := range refs {
			present, err := works.HasAsset(ctx, int64(ref.Project), string(ref.Version), string(assetName))
			if err != nil {
				return nil, err
			}
			out[ref] = present
		}
		return out, nil
	}
	client := coreclient.Client{Site: site, Results: executor}
	cold := cfg.Discovery.ColdStart
	settings := d.Settings{
		Collection: d.CollectionDefaults{
			Archive:         cold.Archive,
			InitialMean:     cold.Comments.InitialMean,
			IncrementalMean: cold.Comments.IncrementalMean,
			SaveRate:        cold.Comments.SaveRate,
			Repair: map[d.RepairReason]float64{
				d.RepairMissing:     cold.Repair.Missing,
				d.RepairLost:        cold.Repair.Lost,
				d.RepairBadHash:     cold.Repair.BadHash,
				d.RepairTimeout:     cold.Repair.Timeout,
				d.RepairServerError: cold.Repair.ServerError,
			},
		},
		Enabled: *cfg.Discovery.Enabled,
		Refresh: d.Probability(cfg.Discovery.ColdStart.Refresh), Rescan: d.Probability(cfg.Discovery.ColdStart.Rescan),
		Bounds: d.IDRange{Low: d.ProjectID(cfg.Discovery.StartID), High: d.ProjectID(cfg.Discovery.EndID)},
		BatchLimits: map[d.Group]int{
			d.GroupRescan: cfg.Discovery.Batches.Rescan, d.GroupRefresh: cfg.Discovery.Batches.Refresh,
			d.GroupComments: cfg.Discovery.Batches.Comments, d.GroupArchive: cfg.Discovery.Batches.Archive, d.GroupRepair: cfg.Discovery.Batches.Repair,
		},
		BatchSize: int(cfg.Discovery.BatchSize), ColdStart: d.Probability(cfg.Discovery.ColdStart.InitialHitRate),
	}
	for _, task := range cfg.Discovery.TrackTaskTypes {
		settings.Track = append(settings.Track, d.TaskType(task))
	}
	engine := d.Engine{Store: repo, Core: client, Results: client, Defaults: client, Settings: settings, Subscription: "scratch-discovery", Timing: timings}
	if err = engine.Start(ctx); err != nil {
		return err
	}
	if *incremental {
		if err = repo.StartEstimates(ctx, time.Now().UTC()); err != nil {
			return err
		}
		repo.Estimates.Clock = time.Now
		defer repo.Estimates.Close()
	}
	fmt.Fprintln(out, "scheduler, executor and archive clients enabled")
	if *once {
		now := time.Now().UTC()
		reconcileErr := engine.Reconcile(ctx, now)
		if _, pruneErr := repo.PruneTimings(ctx, now.Add(-30*24*time.Hour)); pruneErr != nil {
			fmt.Fprintf(out, "timing cleanup failed: %v\n", pruneErr)
		}
		progress, stepErr := engine.Step(ctx, now)
		if err := errors.Join(reconcileErr, stepErr); err != nil {
			return err
		}
		fmt.Fprintf(out, "iteration complete progress=%t\n", progress)
		return nil
	}
	repo.EnablePrefetch()
	var wg sync.WaitGroup
	wg.Go(func() { engine.RunSubmissions(ctx) })
	wg.Go(func() { engine.RunReceipts(ctx) })
	defer wg.Wait()
	for {
		now := time.Now().UTC()
		var nextTimingPrune time.Time

		more, pruneErr := repo.PruneTimings(ctx, now.Add(-30*24*time.Hour))
		switch {
		case pruneErr != nil:
			fmt.Fprintf(out, "timing cleanup failed: %v\n", pruneErr)
			nextTimingPrune = time.Now().Add(time.Minute)
		case more:
			nextTimingPrune = time.Now().Add(time.Second)
		default:
			nextTimingPrune = time.Now().Add(24 * time.Hour)
		}
		timer := time.NewTimer(time.Until(nextTimingPrune))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

type bearerTransport struct {
	base  http.RoundTripper
	token string
	host  string
}

func (c bearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := c.base
	if base == nil {
		base = http.DefaultTransport
	}
	clone := req.Clone(req.Context())
	if clone.URL.Host != c.host {
		return nil, fmt.Errorf("archive authorization target mismatch")
	}
	clone.Header.Set("Authorization", "Bearer "+c.token)
	return base.RoundTrip(clone)
}
