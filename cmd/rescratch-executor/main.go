package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/goplus/rescratch/config"
	syncservice "github.com/goplus/rescratch/internal/executor/service"
	"github.com/goplus/rescratch/internal/postgres"
	"github.com/goplus/rescratch/internal/server"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], net.Listen); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		slog.Error("Executor stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, listen func(string, string) (net.Listener, error)) error {
	cfg, err := server.Config("rescratch-executor", args, config.LoadExecutor)
	if err != nil {
		return err
	}
	return syncservice.Run(ctx, serviceConfig(cfg), listen)
}

// serviceConfig 在命令入口把 YAML 配置转换为服务层参数。
func serviceConfig(cfg config.ExecutorConfig) syncservice.Config {
	out := syncservice.Config{
		Server:  syncservice.Server{Listen: cfg.Server.Listen},
		Archive: syncservice.Archive{URL: cfg.Archive.URL, PublisherTokenEnv: cfg.Archive.PublisherTokenEnv},
		Auth:    syncservice.Auth{ScheduleTokenEnv: cfg.Auth.ScheduleTokenEnv, ReaderTokenEnv: cfg.Auth.ReaderTokenEnv},
		Scratch: syncservice.Scratch{FixtureURL: cfg.Scratch.FixtureURL},
		Collection: syncservice.Collection{
			Workers: cfg.Collection.Workers, MetadataWorkers: cfg.Collection.MetadataWorkers,
			DirectUploadMinBytes: cfg.Collection.DirectUploadMinBytes,
			AssetBufferBytes:     cfg.Collection.AssetBufferBytes,
			AssetCheckWorkers:    cfg.Collection.AssetCheckWorkers, AssetUploadWorkers: cfg.Collection.AssetUploadWorkers,
			AssetWorkers: cfg.Collection.AssetWorkers, RequestsPerSecond: cfg.Collection.RequestsPerSecond,
			ProjectTimeBudget: cfg.Collection.ProjectTimeBudget,
		},
		OpenDatabase: func() (*sql.DB, error) { return postgres.Open(cfg.Database, false) },
	}
	if cfg.Executor != nil {
		out.Executor = &syncservice.ExecutorNode{ID: cfg.Executor.ID, RxBytesPerSec: cfg.Executor.RxBytesPerSec, TxBytesPerSec: cfg.Executor.TxBytesPerSec}
	}
	return out
}
