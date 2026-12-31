package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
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
	path := fs.String("config", "", "调度服务 YAML 配置路径")
	listen := fs.String("listen", "127.0.0.1:8093", "Discovery 和 Executor 共用的回环监听地址")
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
	p, err := schedulerpg.PolicyFromConfig(cfg, 30*time.Minute)
	if err != nil {
		return err
	}
	core, err := schedulerpg.NewCore(db, p)
	if err != nil {
		return err
	}
	pullTokens := make(map[string]string)
	for _, e := range cfg.Executors {
		token := os.Getenv(e.TokenEnv)
		if !schedulerapi.ValidSiteToken(token) || pullTokens[token] != "" {
			return fmt.Errorf("执行器 %s 需要独立且有效的令牌", e.ID)
		}
		pullTokens[token] = e.ID
	}
	host, _, err := net.SplitHostPort(*listen)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return errors.New("-listen requires a loopback IP address")
	}
	siteToken := os.Getenv("RESCRATCH_SCHEDULER_SITE_TOKEN")
	if pullTokens[siteToken] != "" || !schedulerapi.ValidSiteToken(siteToken) {
		return errors.New("a distinct RESCRATCH_SCHEDULER_SITE_TOKEN is required")
	}
	site, err := schedulerpg.OpenSite(ctx, db, "scratch", "scratch-discovery")
	if err != nil {
		return err
	}
	handler, err := schedulerhttp.NewHandlerWithExecutor(site, siteToken, schedulerhttp.ExecutorPullConfig{Puller: core, Tokens: pullTokens}, core)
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
	group.Go(func() error { return refillReady(ctx, core, cfg.ReadyQueue) })
	return group.Wait()
}

func refillReady(ctx context.Context, core *schedulerpg.Core, cfg config.ReadyQueueConfig) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	recovery := time.NewTicker(time.Second)
	defer recovery.Stop()
	for {
		var err error
		select {
		case <-ctx.Done():
			return nil
		case <-recovery.C:
			err = core.RecoverReadyLeases(ctx)
			if err == nil {
				err = core.CleanupAcknowledged(ctx)
			}
		case <-ticker.C:
			_, err = core.RefillReady(ctx, cfg.LowWatermark, cfg.TargetWatermark, cfg.BatchSize, cfg.MaxSize)
		}
		if errors.Is(err, schedulerpg.ErrFenced) {
			return err
		}
		if err != nil && ctx.Err() == nil {
			slog.Warn("调度队列维护失败", "error", err)
		}
	}
}
