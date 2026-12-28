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
	core, err := schedulerpg.NewCore(db, p)
	if err != nil {
		return err
	}
	clients := make(map[string]executorhttp.Client)
	executorIDs := make(map[string]string)
	executorTokens := make(map[string]bool)
	if len(cfg.Executors) > 0 {
		for _, e := range cfg.Executors {
			t := os.Getenv(e.TokenEnv)
			clients[e.Endpoint] = executorhttp.Client{BaseURL: e.Endpoint, Token: t, HTTP: &http.Client{Timeout: 10 * time.Second}}
			executorIDs[e.Endpoint] = e.ID
			executorTokens[t] = true
		}
	} else {
		clients[*endpoint] = executorhttp.Client{BaseURL: *endpoint, Token: *token, HTTP: &http.Client{Timeout: 10 * time.Second}}
		executorTokens[*token] = true
	}
	for _, client := range clients {
		if err := client.Validate(); err != nil {
			return err
		}
	}
	host, _, err := net.SplitHostPort(*listen)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return errors.New("-listen requires a loopback IP address")
	}
	siteToken := os.Getenv("RESCRATCH_SCHEDULER_SITE_TOKEN")
	if executorTokens[siteToken] || !schedulerapi.ValidSiteToken(siteToken) {
		return errors.New("a distinct RESCRATCH_SCHEDULER_SITE_TOKEN is required")
	}
	site, err := schedulerpg.OpenSite(ctx, db, "scratch", "scratch-discovery")
	if err != nil {
		return err
	}
	handler, err := schedulerhttp.NewHandler(site, siteToken)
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
	group.Go(func() error { return dispatch(ctx, core, p, clients, executorIDs) })
	return group.Wait()
}

func dispatch(ctx context.Context, core *schedulerpg.Core, p scheduler.Policy, clients map[string]executorhttp.Client, executorIDs map[string]string) error {
	adapter := executorhttp.Router{Clients: clients}
	dispatcher := scheduler.Dispatcher{Outbox: core, Adapter: adapter}
	runtimes := make(map[string]*executorRuntime, len(clients))
	for endpoint, client := range clients {
		runtimes[endpoint] = &executorRuntime{client: client}
	}
	backoff := time.Second
	for {
		pollCtx, pollCancel := context.WithCancel(ctx)
		pollGroup, _ := errgroup.WithContext(pollCtx)
		for endpoint, node := range runtimes {
			endpoint, node := endpoint, node
			pollGroup.Go(func() error {
				nodeCtx, cancel := context.WithTimeout(pollCtx, 3*time.Second)
				defer cancel()
				return pollExecutor(nodeCtx, core, p, endpoint, executorIDs[endpoint], node)
			})
		}
		pollErr := pollGroup.Wait()
		pollCancel()
		if errors.Is(pollErr, schedulerpg.ErrFenced) {
			return pollErr
		}
		if pollErr != nil {
			slog.Warn("部分 Executor 轮询失败", "error", pollErr)
		}
		if err := core.ReconcilePending(ctx, adapter); err != nil {
			if errors.Is(err, executorhttp.ErrEndpointNotConfigured) {
				slog.Warn("跳过未配置执行器的在途任务，继续调度其他节点", "error", err)
			} else {
				if err = waitRetry(ctx, &backoff, err); err != nil {
					return err
				}
				continue
			}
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

type executorRuntime struct {
	client                  executorhttp.Client
	processSession, session string
}

func pollExecutor(ctx context.Context, core *schedulerpg.Core, p scheduler.Policy, endpoint, expectedID string, node *executorRuntime) error {
	snapshot, err := node.client.Heartbeat(ctx)
	if err != nil {
		slog.Warn("Executor 心跳失败", "endpoint", endpoint, "error", err)
		return nil
	}
	if snapshot.ExecutorID != expectedID && expectedID != "" {
		slog.Warn("Executor ID 与配置不一致", "endpoint", endpoint, "expected", expectedID, "actual", snapshot.ExecutorID)
		return nil
	}
	if snapshot.ExecutorID == "" || snapshot.SessionID == "" || snapshot.Capacity.Slots == nil || *snapshot.Capacity.Slots < 1 {
		slog.Warn("Executor 心跳无可用执行位", "endpoint", endpoint, "executor_id", snapshot.ExecutorID)
		return nil
	}
	if node.session == "" || snapshot.SessionID != node.processSession {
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
		registered, err := core.RegisterExecutor(ctx, schedulerapi.ExecutorRegistration{ExecutorID: snapshot.ExecutorID, Endpoint: endpoint, TaskTypes: kinds, ResourcePoolIDs: poolIDs, MaxConcurrency: int32(*snapshot.Capacity.Slots)})
		if err != nil {
			if errors.Is(err, schedulerpg.ErrFenced) {
				return err
			}
			slog.Warn("Executor 注册失败", "endpoint", endpoint, "error", err)
			return nil
		}
		node.session, node.processSession = registered, snapshot.SessionID
	}
	snapshot.SessionID = node.session
	if err := core.Heartbeat(ctx, snapshot); err != nil {
		if errors.Is(err, schedulerpg.ErrFenced) {
			return err
		}
		slog.Warn("Executor 心跳写入失败", "endpoint", endpoint, "error", err)
		return nil
	}
	reports, err := node.client.Reports(ctx)
	if err != nil {
		slog.Warn("Executor 报告读取失败", "endpoint", endpoint, "error", err)
		return nil
	}
	for _, report := range reports {
		var reportErr error
		if terminalReport(report.State) {
			reportErr = core.AcceptFinal(ctx, snapshot.ExecutorID, endpoint, report)
		} else {
			reportErr = core.Report(ctx, report)
		}
		if reportErr == nil {
			reportErr = node.client.Confirm(ctx, report)
		} else if errors.Is(reportErr, schedulerpg.ErrInvalidReport) || errors.Is(reportErr, schedulerpg.ErrStaleReport) {
			slog.Error("Core 拒绝报告，申请隔离", "endpoint", endpoint, "dispatch_id", report.DispatchID, "sequence", report.Sequence, "error", reportErr)
			if err := node.client.Quarantine(ctx, report); err != nil {
				slog.Error("Executor 报告隔离失败", "endpoint", endpoint, "dispatch_id", report.DispatchID, "sequence", report.Sequence, "error", err)
			}
		}
		if errors.Is(reportErr, schedulerpg.ErrFenced) {
			return reportErr
		}
		if reportErr != nil {
			slog.Warn("任务报告待对账", "endpoint", endpoint, "dispatch_id", report.DispatchID, "error", reportErr)
		}
	}
	return nil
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
