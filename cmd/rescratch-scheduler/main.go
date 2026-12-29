package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
	executorhttp "github.com/goplus/rescratch/internal/executor/http"
	"github.com/goplus/rescratch/internal/scheduler"
	schedulerhttp "github.com/goplus/rescratch/internal/scheduler/http"
	schedulerpg "github.com/goplus/rescratch/internal/scheduler/postgres"
	"github.com/goplus/rescratch/internal/scheduler/siteconfig"
	"github.com/goplus/rescratch/internal/server"
	_ "github.com/lib/pq"
	"golang.org/x/sync/errgroup"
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
		*endpoint = schedulerapi.EndpointKey(*endpoint)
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
	wake := make(signalQueue, 1)
	handler, err := schedulerhttp.NewHandler(notifyingSite{site, wake}, siteToken)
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
	group.Go(func() error { return dispatch(ctx, core, p, clients, executorIDs, wake) })
	return group.Wait()
}

type executorRuntime struct {
	client                                executorhttp.Client
	id, processSession, session, verified string
}

func pollExecutor(ctx context.Context, core *schedulerpg.Core, p scheduler.Policy, endpoint, expectedID string, node *executorRuntime) error {
	node.verified = ""
	snapshot, err := node.client.Heartbeat(ctx)
	if err != nil {
		slog.Warn("Executor 心跳失败", "endpoint", endpoint, "error", err)
		return nil
	}
	if snapshot.ExecutorID != expectedID && expectedID != "" {
		slog.Warn("Executor ID 与配置不一致", "endpoint", endpoint, "expected", expectedID, "actual", snapshot.ExecutorID)
		return nil
	}
	if snapshot.ExecutorID == "" || snapshot.SessionID == "" {
		slog.Warn("Executor 心跳缺少节点或进程标识", "endpoint", endpoint)
		return nil
	}
	register := node.session == "" || node.id != snapshot.ExecutorID || snapshot.SessionID != node.processSession
	// 已注册会话必须写入缺测或零执行位的快照，立即覆盖旧的可接单状态。
	if register && (snapshot.Capacity.Slots == nil || *snapshot.Capacity.Slots < 1 || *snapshot.Capacity.Slots > math.MaxInt32) {
		slog.Warn("Executor 心跳无可用执行位", "endpoint", endpoint, "executor_id", snapshot.ExecutorID)
		return nil
	}
	if register {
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
		node.id, node.session, node.processSession = snapshot.ExecutorID, registered, snapshot.SessionID
	}
	snapshot.SessionID = node.session
	if err := core.Heartbeat(ctx, snapshot); err != nil {
		if errors.Is(err, schedulerpg.ErrFenced) {
			return err
		}
		slog.Warn("Executor 心跳写入失败", "endpoint", endpoint, "error", err)
		return nil
	}
	node.verified = snapshot.ExecutorID
	return nil
}

func (l *loops) reports(ctx context.Context, endpoint, id string) error {
	client := l.clients[endpoint]
	fetch, cancel := context.WithTimeout(ctx, 5*time.Second)
	reports, err := client.Reports(fetch)
	cancel()
	if err != nil {
		return err
	}
	for _, report := range reports {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err = l.applyReport(ctx, client, id, endpoint, report)
		if errors.Is(err, schedulerpg.ErrFenced) {
			return err
		}
		// Executor 领取时已为单条报告安排重试。处理中产生新序号也可能使旧确认失效。
		// 不让一条失败的确认拖住该节点后续的所有终态。
		if err != nil && ctx.Err() == nil {
			slog.Warn("任务报告待对账", "endpoint", endpoint, "dispatch_id", report.DispatchID, "sequence", report.Sequence, "error", err)
		}
	}
	return ctx.Err()
}

func (l *loops) applyReport(ctx context.Context, client executorhttp.Client, id, endpoint string, report schedulerapi.ExecutionReport) error {
	save, cancel := context.WithTimeout(ctx, 5*time.Second)
	start := time.Now()
	var err error
	if terminalReport(report.State) {
		err = l.core.AcceptFinal(save, id, endpoint, report)
	} else {
		err = l.core.Report(save, report)
	}
	cancel()
	l.stats.observe("settle", start)
	ack, done := context.WithTimeout(ctx, 5*time.Second)
	defer done()
	if errors.Is(err, schedulerpg.ErrInvalidReport) || errors.Is(err, schedulerpg.ErrStaleReport) {
		slog.Error("Core 拒绝报告，申请隔离", "endpoint", endpoint, "dispatch_id", report.DispatchID, "sequence", report.Sequence, "error", err)
		return client.Quarantine(ack, report)
	}
	if err != nil {
		return err
	}
	if terminalReport(report.State) {
		l.wake.notify()
	}
	defer l.stats.observe("confirm", time.Now())
	return client.Confirm(ack, report)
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
