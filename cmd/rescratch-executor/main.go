package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/server"
	"github.com/goplus/rescratch/internal/sync/service"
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
	return syncservice.Run(ctx, "Executor", cfg, listen)
}
