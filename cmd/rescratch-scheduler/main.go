package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	schedulerhttp "github.com/goplus/rescratch/internal/scheduler/http"
	"github.com/goplus/rescratch/internal/server"
	"golang.org/x/sync/errgroup"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"database/sql"
	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
	executorhttp "github.com/goplus/rescratch/internal/executor/http"
	"github.com/goplus/rescratch/internal/scheduler"
	schedulerpg "github.com/goplus/rescratch/internal/scheduler/postgres"
	"github.com/goplus/rescratch/internal/scheduler/siteconfig"
	_ "github.com/lib/pq"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	apply := len(args) >= 2 && args[0] == "config" && args[1] == "apply"
	if apply {
		args = args[2:]
	}
	fs := flag.NewFlagSet("rescratch-scheduler", flag.ContinueOnError)
	mode := fs.String("bandwidth-mode", "off", "off, observe or enforce")
	path := fs.String("config", "", "Scheduler Core YAML configuration")
	listen := fs.String("listen", "127.0.0.1:8093", "loopback address for Discovery submissions")
	endpoint := fs.String("executor-url", "", "Executor private URL")
	token := fs.String("executor-token", "", "Executor scheduler token")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *path == "" {
		return errors.New("-config is required")
	}
	cfg, err := config.LoadScheduler(*path)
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
	if apply {
		return schedulerpg.ApplySiteConfig(ctx, db, siteconfig.FromConfig(cfg))
	}
	p, err := schedulerpg.PublishedPolicy(ctx, db, 15*time.Second, 30*time.Minute)
	if err != nil {
		return err
	}
	p.BandwidthMode = *mode
	core, err := schedulerpg.NewCore(db, p)
	if err != nil {
		return err
	}
	adapter := executorhttp.Client{BaseURL: *endpoint, Token: *token, HTTP: &http.Client{Timeout: 10 * time.Second}}
	if err := adapter.Validate(); err != nil {
		return err
	}
	host, _, err := net.SplitHostPort(*listen)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return errors.New("-listen requires a loopback IP address")
	}
	siteToken := os.Getenv("RESCRATCH_SCHEDULER_SITE_TOKEN")
	if siteToken == *token || !schedulerapi.ValidSiteToken(siteToken) {
		return errors.New("a distinct RESCRATCH_SCHEDULER_SITE_TOKEN is required")
	}
	site, err := schedulerpg.OpenSite(ctx, db, "scratch", "scratch-discovery")
	if err != nil {
		return err
	}
	wake := make(chan struct{}, 1)
	handler, err := schedulerhttp.NewNotifyingHandler(site, siteToken, wake)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := core.Takeover(ctx); err != nil {
		return err
	}
	group, ctx := errgroup.WithContext(ctx)
	group.Go(func() error {
		return server.ServeListener(ctx, "scheduler", listener, server.WithHealth(handler, db.PingContext))
	})
	nodes := make(chan string, 1)
	group.Go(func() error { return settle(ctx, core, adapter, nodes, wake) })
	group.Go(func() error { return dispatch(ctx, core, p, adapter, nodes, wake) })
	return group.Wait()
}

func dispatch(ctx context.Context, core *schedulerpg.Core, p scheduler.Policy, adapter executorhttp.Client, nodes chan<- string, wake <-chan struct{}) error {
	endpoint := adapter.BaseURL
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
				ExecutorID: snapshot.ExecutorID, Endpoint: endpoint, TaskTypes: kinds,
				ResourcePoolIDs: poolIDs, MaxConcurrency: int32(*snapshot.Capacity.Slots),
			})
			if err != nil {
				if err = waitRetry(ctx, &backoff, err); err != nil {
					return err
				}
				continue
			}
			session, processSession = registered, snapshot.SessionID
		}
		// HTTP 心跳返回的是执行器进程代次，Core 心跳必须使用注册后返回的会话。
		snapshot.SessionID = session
		if err := core.Heartbeat(ctx, snapshot); err != nil {
			if err = waitRetry(ctx, &backoff, err); err != nil {
				return err
			}
			continue
		}
		select {
		case nodes <- snapshot.ExecutorID:
		default:
		}
		if err := core.ReconcilePending(ctx, adapter); err != nil {
			if err = waitRetry(ctx, &backoff, err); err != nil {
				return err
			}
			continue
		}
		// 在同一份心跳上连续占位。定期重采样，不能让长队列饿死心跳。
		until := time.Now().Add(100 * time.Millisecond)
		for {
			delivery, err := dispatcher.DispatchNext(ctx)
			if err != nil {
				if err = waitRetry(ctx, &backoff, err); err != nil {
					return err
				}
				break
			}
			backoff = time.Second
			if delivery == nil {
				select {
				case <-ctx.Done():
					return nil
				case <-wake:
				case <-time.After(75 * time.Millisecond):
				}
				break
			}
			if time.Now().After(until) {
				break
			}
		}
	}
}

func settle(ctx context.Context, core *schedulerpg.Core, adapter executorhttp.Client, nodes <-chan string, wake chan<- struct{}) error {
	backoff := time.Second
	for {
		var node string
		select {
		case <-ctx.Done():
			return nil
		case node = <-nodes:
		}
		reports, err := adapter.Reports(ctx)
		if err != nil {
			if err = waitRetry(ctx, &backoff, err); err != nil {
				return err
			}
			continue
		}
		for _, report := range reports {
			if terminalReport(report.State) {
				err = core.AcceptFinal(ctx, node, adapter.BaseURL, report)
			} else {
				err = core.Report(ctx, report)
			}
			// 新进度可能已经覆盖旧序号。单条确认失败不能拖住其他任务的续租和对账。
			if err == nil {
				if terminalReport(report.State) {
					select {
					case wake <- struct{}{}:
					default:
					}
				}
				err = adapter.Confirm(ctx, report)
			} else if errors.Is(err, schedulerpg.ErrInvalidReport) || errors.Is(err, schedulerpg.ErrStaleReport) {
				slog.Error("Core 拒绝报告，申请隔离", "dispatch_id", report.DispatchID, "sequence", report.Sequence, "error", err)
				err = adapter.Quarantine(ctx, report)
			}
			if errors.Is(err, schedulerpg.ErrFenced) {
				return err
			}
			if err != nil {
				slog.Warn("任务报告待对账", "dispatch_id", report.DispatchID, "sequence", report.Sequence, "error", err)
			}
		}

		backoff = time.Second
	}
}

func terminalReport(state schedulerapi.AttemptStatus) bool {
	return state == schedulerapi.AttemptSucceeded || state == schedulerapi.AttemptFailed || state == schedulerapi.AttemptCancelled
}

func waitRetry(ctx context.Context, backoff *time.Duration, cause error) error {
	if errors.Is(cause, schedulerpg.ErrFenced) {
		return cause
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if *backoff <= 0 {
		*backoff = time.Second
	}
	slog.Warn("调度暂时失败，稍后重试", "delay", *backoff, "error", cause)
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
