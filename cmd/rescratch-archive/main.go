// Command rescratch-archive serves the private repository and publication API.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/postgres"
	"github.com/goplus/rescratch/internal/server"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		slog.Error(err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	cfg, err := server.Config("rescratch-archive", args, config.LoadArchive)
	if err != nil {
		return err
	}
	db, err := postgres.Open(cfg.Database, false)
	if err != nil {
		return err
	}
	defer db.Close()
	snapshots := storage.NewSnapshots(db)
	var backend archive.Backend
	if cfg.Storage.Driver == "local" {
		backend, err = blob.OpenLocal(cfg.Storage.Local.Dir)
	} else {
		backend, err = blob.OpenKodo(blob.KodoConfig{
			Bucket: cfg.Storage.Kodo.Bucket,
			Region: cfg.Storage.Kodo.Region,
			Prefix: cfg.Storage.Kodo.Prefix,
		}, os.Getenv(cfg.Storage.Kodo.AccessKeyEnv), os.Getenv(cfg.Storage.Kodo.SecretKeyEnv))
	}
	if err != nil {
		return fmt.Errorf("open archive storage: %w", err)
	}
	objects := storage.NewObjects(snapshots, backend)
	defer objects.Close()
	handler, err := archivehttp.NewHandlerWithReader(storage.NewCatalog(db, objects), objects,
		os.Getenv(cfg.Auth.PublisherTokenEnv), os.Getenv(cfg.Auth.ImporterTokenEnv), os.Getenv(cfg.Auth.ReaderTokenEnv), cfg.Repositories)
	if err != nil {
		return err
	}
	return server.Serve(ctx, "archive", cfg.Server.Listen, server.WithHealth(handler, db.PingContext))
}
