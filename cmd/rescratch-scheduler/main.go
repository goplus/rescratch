package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"time"

	"database/sql"
	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
	executorhttp "github.com/goplus/rescratch/internal/executor/http"
	"github.com/goplus/rescratch/internal/scheduler"
	schedulerpg "github.com/goplus/rescratch/internal/scheduler/postgres"
	_ "github.com/lib/pq"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("rescratch-scheduler", flag.ContinueOnError)
	path := fs.String("config", "", "Scheduler Core YAML configuration")
	endpoint := fs.String("executor-url", "", "Executor private URL")
	token := fs.String("executor-token", "", "Executor scheduler token")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *path == "" {
		return errors.New("-config is required")
	}
	_, err := config.LoadScheduler(*path)
	if err != nil {
		return err
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is required")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return errors.New("invalid scheduler database configuration")
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return errors.New("cannot connect to scheduler database")
	}
	p, err := schedulerpg.PublishedPolicy(ctx, db, 15*time.Second, 30*time.Minute)
	if err != nil {
		return err
	}
	core, err := schedulerpg.NewCore(db, p)
	if err != nil {
		return err
	}
	adapter := executorhttp.Client{BaseURL: *endpoint, Token: *token, HTTP: &http.Client{Timeout: 10 * time.Second}}
	if err := adapter.Validate(); err != nil {
		return err
	}
	if err := core.Takeover(ctx); err != nil {
		return err
	}
	dispatcher := scheduler.Dispatcher{Outbox: core, Adapter: adapter}
	var session, processSession string
	for {
		snapshot, err := adapter.Heartbeat(ctx)
		if err != nil {
			return err
		}
		if snapshot.ExecutorID == "" || snapshot.SessionID == "" || snapshot.Capacity.Slots == nil || *snapshot.Capacity.Slots < 1 {
			return errors.New("executor heartbeat has no usable execution slots")
		}
		if session == "" || snapshot.SessionID != processSession {
			processSession = snapshot.SessionID
			kinds := make([]string, 0, len(p.Types))
			pools := map[string]bool{}
			for kind, profile := range p.Types {
				kinds = append(kinds, kind)
				for _, pool := range profile.ResourcePoolIDs {
					pools[pool] = true
				}
			}
			slices.Sort(kinds)
			poolIDs := make([]string, 0, len(pools))
			for pool := range pools {
				poolIDs = append(poolIDs, pool)
			}
			slices.Sort(poolIDs)
			registered, err := core.RegisterExecutor(ctx, schedulerapi.ExecutorRegistration{
				ExecutorID: snapshot.ExecutorID, Endpoint: *endpoint, TaskTypes: kinds,
				ResourcePoolIDs: poolIDs, MaxConcurrency: int32(*snapshot.Capacity.Slots),
			})
			if err != nil {
				return err
			}
			session = registered
		}
		// HTTP 心跳返回的是执行器进程代次，Core 心跳必须使用注册后返回的会话。
		snapshot.SessionID = session
		if err := core.Heartbeat(ctx, snapshot); err != nil {
			return err
		}
		reports, err := adapter.Reports(ctx)
		if err != nil {
			return err
		}
		for _, report := range reports {
			if err := core.Report(ctx, report); err != nil {
				return err
			}
			if err := adapter.Confirm(ctx, report); err != nil {
				return err
			}
		}
		if err := core.ReconcilePending(ctx, adapter); err != nil {
			return err
		}
		delivery, err := dispatcher.DispatchNext(ctx)
		if err != nil {
			return err
		}
		if delivery == nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
		}
	}
}
