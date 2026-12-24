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
	if len(args) >= 2 && args[0] == "config" && args[1] == "apply" {
		return applyConfig(ctx, args[2:])
	}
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
	backoff := time.Second
	for {
		snapshot, err := adapter.Heartbeat(ctx)
		if err != nil {
			if err = waitRetry(ctx, &backoff, err); err != nil {
				return err
			}
			continue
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
				if err = waitRetry(ctx, &backoff, err); err != nil {
					return err
				}
				continue
			}
			session = registered
		}
		// HTTP 心跳返回的是执行器进程代次，Core 心跳必须使用注册后返回的会话。
		snapshot.SessionID = session
		if err := core.Heartbeat(ctx, snapshot); err != nil {
			if err = waitRetry(ctx, &backoff, err); err != nil {
				return err
			}
			continue
		}
		reports, err := adapter.Reports(ctx)
		if err != nil {
			if err = waitRetry(ctx, &backoff, err); err != nil {
				return err
			}
			continue
		}
		for _, report := range reports {
			var reportErr error
			if terminalReport(report.State) {
				reportErr = core.AcceptFinal(ctx, snapshot.ExecutorID, *endpoint, report)
			} else {
				reportErr = core.Report(ctx, report)
			}
			if reportErr != nil {
				if err = waitRetry(ctx, &backoff, reportErr); err != nil {
					return err
				}
				continue
			}
			if err := adapter.Confirm(ctx, report); err != nil {
				if err = waitRetry(ctx, &backoff, err); err != nil {
					return err
				}
				continue
			}
		}
		if err := core.ReconcilePending(ctx, adapter); err != nil {
			if err = waitRetry(ctx, &backoff, err); err != nil {
				return err
			}
			continue
		}
		delivery, err := dispatcher.DispatchNext(ctx)
		if err != nil {
			if err = waitRetry(ctx, &backoff, err); err != nil {
				return err
			}
			continue
		}
		backoff = time.Second
		if delivery == nil {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(time.Second):
			}
		}
	}
}

// applyConfig 将调度策略写入 Core 数据库。该命令只更新配置声明的组和任务类型，
// 不启动常驻调度循环，也不重置已有的公平进度和资源占用。
func applyConfig(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("rescratch-scheduler config apply", flag.ContinueOnError)
	path := fs.String("config", "", "Scheduler Core YAML configuration")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *path == "" {
		return errors.New("-config is required")
	}
	c, err := config.LoadScheduler(*path)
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
	if err = db.PingContext(ctx); err != nil {
		return errors.New("cannot connect to scheduler database")
	}
	return schedulerpg.ApplySiteConfig(ctx, db, c)
}

func terminalReport(state schedulerapi.AttemptStatus) bool {
	return state == schedulerapi.AttemptSucceeded || state == schedulerapi.AttemptFailed || state == schedulerapi.AttemptCancelled
}

func waitRetry(ctx context.Context, backoff *time.Duration, cause error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if *backoff <= 0 {
		*backoff = time.Second
	}
	timer := time.NewTimer(*backoff)
	select {
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()
	case <-timer.C:
	}
	*backoff = min(*backoff*2, 30*time.Second)
	return nil
}
