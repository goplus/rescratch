package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	sc "github.com/goplus/rescratch/api/scheduler/client"
	"github.com/goplus/rescratch/config"
	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/discovery/coreclient"
	pg "github.com/goplus/rescratch/internal/discovery/postgres"
)

func runPlanner(ctx context.Context, repo *pg.Store, site *sc.Client, cfg config.Discovery, once bool, period time.Duration, growth string, out io.Writer) error {
	p := coreclient.Planner{Site: site, Store: repo, Limit: min(int(cfg.BatchSize), d.MaxScanWindow), Now: time.Now, Policy: d.RevisitPolicy{Retry: time.Hour}}
	parts := strings.Split(growth, ",")
	if len(parts) != 3 || period < time.Second {
		return errors.New("invalid daily growth thresholds or rescan interval")
	}
	for i, s := range parts {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n < 0 {
			return errors.New("daily growth requires three non-negative integers")
		}
		p.Policy.Daily[i] = n
	}
	if err := repo.RegisterScanRanges(ctx, d.IDRange{Low: d.ProjectID(cfg.StartID), High: d.ProjectID(cfg.EndID)}); err != nil {
		return err
	}
	var nextSchedule time.Time
	produce := func() (bool, error) {
		if !*cfg.Enabled {
			return false, nil
		}
		now := p.Now()
		if !now.Before(nextSchedule) {
			if err := repo.ScheduleRescans(ctx, now, period); err != nil {
				return false, err
			}
			nextSchedule = now.Add(time.Minute)
		}
		var all error
		var progress bool
		for _, mode := range []string{"refresh", "rescan", "discovery"} {
			ok, err := p.SubmitDue(ctx, mode)
			progress = progress || ok
			all = errors.Join(all, err)
		}
		ok, err := p.Scan(ctx)
		return progress || ok, errors.Join(all, err)
	}
	consume := func() (bool, error) { return p.Collect(ctx) }
	if once {
		received, err := consume()
		if err != nil {
			return err
		}
		submitted, err := produce()
		if err == nil {
			fmt.Fprintf(out, "checkpoint iteration complete received=%t submitted=%t\n", received, submitted)
		}
		return err
	}
	loop := func(name string, step func() (bool, error)) {
		for ctx.Err() == nil {
			progress, err := step()
			if err != nil {
				slog.Warn(name, "error", err)
			}
			if progress && err == nil {
				continue
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}
	var wg sync.WaitGroup
	wg.Go(func() { loop("discovery results", consume) })
	wg.Go(func() { loop("discovery submissions", produce) })
	wg.Wait()
	return ctx.Err()
}
