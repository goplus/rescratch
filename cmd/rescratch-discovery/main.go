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
	db, err := postgres.Open(cfg.Database, false)
	if err != nil {
		return err
	}
	defer db.Close()
	site, err := schedulerpg.OpenSite(ctx, db, "scratch", "scratch-discovery")
	if err != nil {
		return err
	}
	repo := &store.Store{DB: db}
	client := coreclient.Client{Site: site}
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
