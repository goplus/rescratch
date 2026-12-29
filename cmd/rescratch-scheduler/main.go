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

// 每次预留都限定在本轮核验通过的会话中，避免心跳失效前继续向离线节点派发。
type roundOutbox struct {
	*schedulerpg.Core
	sessions map[string]string
}

func (o roundOutbox) Reserve(ctx context.Context) (*scheduler.Delivery, error) {
	return o.ReserveOn(ctx, o.sessions)
}

type executorRuntime struct {
	client                            executorhttp.Client
	processSession, session, verified string
	retryAt                           time.Time
	delay                             time.Duration
}

func (n *executorRuntime) retryLater() {
	n.delay = min(max(n.delay*2, time.Second), 10*time.Second)
	n.retryAt = time.Now().Add(n.delay)
}

func dispatch(ctx context.Context, core *schedulerpg.Core, p scheduler.Policy, clients map[string]executorhttp.Client, executorIDs map[string]string) error {
	nodes := make(map[string]*executorRuntime, len(clients))
	for endpoint, client := range clients {
		nodes[endpoint] = &executorRuntime{client: client}
	}
	backoff := time.Second
	for {
		delivery, err := dispatchRound(ctx, core, p, nodes, executorIDs)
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

func dispatchRound(ctx context.Context, core *schedulerpg.Core, p scheduler.Policy, nodes map[string]*executorRuntime, ids map[string]string) (*scheduler.Delivery, error) {
	group, pollCtx := errgroup.WithContext(ctx)
	for endpoint, node := range nodes {
		node.verified = ""
		if time.Now().Before(node.retryAt) {
			continue
		}
		group.Go(func() error {
			call, cancel := context.WithTimeout(pollCtx, 3*time.Second)
			defer cancel()
			err := pollExecutor(call, core, p, endpoint, ids[endpoint], node)
			if err == nil && node.verified == "" {
				node.retryLater()
			}
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	router := executorhttp.Router{Clients: map[string]executorhttp.Client{}, Verified: map[string]string{}}
	for endpoint, node := range nodes {
		router.Clients[endpoint] = node.client
		if node.verified != "" {
			router.Verified[endpoint] = node.verified
		}
	}
	if err := core.ReconcilePending(ctx, router); err != nil {
		return nil, err
	}
	outbox := roundOutbox{core, map[string]string{}}
	for endpoint, node := range nodes {
		if node.verified == "" {
			continue
		}
		if router.Verified[endpoint] == "" {
			node.retryLater()
			continue
		}
		outbox.sessions[node.verified] = node.session
	}
	dispatcher := scheduler.Dispatcher{Outbox: outbox, Adapter: router}
	delivery, err := dispatcher.DispatchNext(ctx)
	// 写回失败时 Dispatcher 返回组合错误，须交给外层处理，不能用 errors.As 解包后忽略。
	_, remoteFailure := err.(*executorhttp.DispatchError)
	for endpoint := range router.Verified {
		if !remoteFailure || delivery == nil || schedulerapi.EndpointKey(delivery.Target.Endpoint) != endpoint {
			nodes[endpoint].delay = 0
		}
	}
	if remoteFailure && delivery != nil {
		endpoint := schedulerapi.EndpointKey(delivery.Target.Endpoint)
		nodes[endpoint].retryLater()
		slog.Warn("派发响应未知，等待原节点对账", "endpoint", endpoint, "dispatch_id", delivery.Dispatch.DispatchID, "error", err)
		return delivery, nil
	}
	return delivery, err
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
	if snapshot.ExecutorID == "" || snapshot.SessionID == "" {
		slog.Warn("Executor 心跳缺少节点或进程标识", "endpoint", endpoint)
		return nil
	}
	register := node.session == "" || snapshot.SessionID != node.processSession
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
	node.verified = snapshot.ExecutorID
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
			continue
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
