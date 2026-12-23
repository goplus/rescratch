package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/goplus/rescratch/config"
	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/discovery/coreclient"
	store "github.com/goplus/rescratch/internal/discovery/postgres"
	"github.com/goplus/rescratch/internal/postgres"
	scheduler "github.com/goplus/rescratch/internal/scheduler"
	schedulerpg "github.com/goplus/rescratch/internal/scheduler/postgres"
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
	schedulerPath := cfg.Scheduler.ConfigPath
	if schedulerPath == "" {
		return errors.New("scheduler.config_path is required")
	}
	schedulerCfg, err := config.LoadScheduler(schedulerPath)
	if err != nil {
		return err
	}
	policy, defaults, err := buildPolicy(schedulerCfg)
	if err != nil {
		return err
	}
	db, err := postgres.Open(cfg.Database, false)
	if err != nil {
		return err
	}
	defer db.Close()
	if err = schedulerpg.Bootstrap(ctx, db, schedulerCfg); err != nil {
		return err
	}
	core, err := schedulerpg.NewCore(db, policy)
	if err != nil {
		return err
	}
	site, err := core.Site("scratch", "scratch-discovery")
	if err != nil {
		return err
	}
	repo := &store.Store{DB: db}
	client := coreclient.Client{Site: site, Results: defaults}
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
		Bounds:    d.IDRange{Low: d.ProjectID(cfg.Discovery.StartID), High: d.ProjectID(cfg.Discovery.EndID)},
		BatchSize: int(cfg.Discovery.BatchSize), ColdStart: d.Probability(cfg.Discovery.ColdStart.InitialHitRate),
	}
	for _, task := range cfg.Discovery.TrackTaskTypes {
		settings.Track = append(settings.Track, d.TaskType(task))
	}
	engine := d.Engine{Store: repo, Core: client, Results: client, Defaults: client, Settings: settings, Subscription: "scratch-discovery"}
	if err = engine.Start(ctx); err != nil {
		return err
	}
	fmt.Fprintln(out, "scheduler core mode: real PostgreSQL Core; result adapter must be provided by the executor integration")
	delay := time.Second
	var nextReconcile time.Time
	for {
		now := time.Now().UTC()
		var reconcileErr error
		if !now.Before(nextReconcile) {
			reconcileErr = engine.Reconcile(ctx, now)
			nextReconcile = time.Now().UTC().Add(time.Second)
		}
		progress, stepErr := engine.Step(ctx, now)
		err = errors.Join(reconcileErr, stepErr)
		if *once {
			if err != nil {
				return err
			}
			fmt.Fprintf(out, "iteration complete progress=%t\n", progress)
			return nil
		}
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			fmt.Fprintf(out, "iteration failed: %v\n", err)
			delay = min(delay*2, 30*time.Second)
		} else {
			delay = time.Second
			if progress {
				continue
			}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

func buildPolicy(c config.SchedulerConfig) (scheduler.Policy, coreclient.Defaults, error) {
	policy := scheduler.Policy{Capacities: map[string]scheduler.Estimate{}, Types: map[string]scheduler.TypePolicy{}, HeartbeatTTL: time.Minute, MaxAttempts: 3}
	defaults := coreclient.Defaults{Values: map[d.TaskType]d.UsageDefault{}}
	for kind, t := range c.TaskTypes {
		defaults.Values[d.TaskType(kind)] = d.UsageDefault{Version: "scheduler-config.v1", TaskType: d.TaskType(kind), BaseObjects: 1, Usage: discoveryUsage(t.DefaultUsage)}
		usage := schedulerapiUsage(t.DefaultUsage)
		duration := int64(1)
		if t.DefaultDurationMS != nil {
			duration = *t.DefaultDurationMS
		}
		policy.Types[kind] = scheduler.TypePolicy{Defaults: scheduler.Estimate{DurationMS: duration, Usage: usage}, ResourcePoolIDs: append([]string(nil), t.ResourcePoolIDs...), AllowZeroCost: t.AllowZeroCost}
	}
	for _, g := range c.SchedulingGroups {
		kind := groupTaskType(g.ID)
		t, ok := c.TaskTypes[kind]
		if !ok {
			return policy, defaults, fmt.Errorf("missing task type %s for scheduler group %s", kind, g.ID)
		}
		capacity := scheduler.Estimate{DurationMS: 1, Usage: schedulerapiUsage(t.DefaultUsage)}
		if t.DefaultDurationMS != nil {
			capacity.DurationMS = *t.DefaultDurationMS
		}
		policy.Capacities[g.ID] = capacity
	}
	for _, group := range []d.Group{d.GroupDiscovery, d.GroupRefresh, d.GroupRescan} {
		if _, ok := policy.Capacities[string(group)]; !ok {
			return policy, defaults, fmt.Errorf("missing scheduler group %s", group)
		}
	}
	return policy, defaults, nil
}

func groupTaskType(group string) string {
	switch group {
	case "scratch-discovery", "scratch-refresh", "scratch-rescan":
		return "scratch.project.metadata.v1"
	case "scratch-archive":
		return "scratch.project.archive.v1"
	case "scratch-comments":
		return "scratch.comments.page.v1"
	case "scratch-repair":
		return "scratch.asset.repair.v1"
	default:
		return ""
	}
}
func schedulerapiUsage(v map[string]int64) map[string]int64 { return v }
func discoveryUsage(v map[string]int64) d.Usage {
	out := d.Usage{}
	if n, ok := v["http_requests"]; ok {
		x := d.RequestCount(n)
		out.HTTPRequests = &x
	}
	if n, ok := v["download_bytes"]; ok {
		x := d.ByteCount(n)
		out.DownloadBytes = &x
	}
	if n, ok := v["upload_bytes"]; ok {
		x := d.ByteCount(n)
		out.UploadBytes = &x
	}
	if n, ok := v["worker_ms"]; ok {
		x := d.Milliseconds(n)
		out.WorkerMS = &x
	}
	return out
}
