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

	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	"github.com/goplus/rescratch/internal/archive/postgres/catalog"
	"github.com/goplus/rescratch/internal/gitserver/storage"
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
	cfg, err := server.Config("rescratch-archive", args)
	if err != nil {
		return err
	}
	db, err := postgres.Open(cfg.Database, false)
	if err != nil {
		return err
	}
	defer db.Close()
	snapshots := storage.NewSnapshots(db)
	var objects *storage.Objects
	if cfg.Blob.Driver == "local" {
		objects, err = storage.OpenLocalObjects(snapshots, cfg.Blob.Dir)
	} else {
		objects, err = storage.OpenKodoObjects(snapshots, storage.KodoConfig{Bucket: cfg.Blob.Bucket, Region: cfg.Blob.Region, Prefix: cfg.Blob.Prefix}, os.Getenv("QINIU_ACCESS_KEY"), os.Getenv("QINIU_SECRET_KEY"))
	}
	if err != nil {
		return fmt.Errorf("open archive storage: %w", err)
	}
	defer objects.Close()
	handler, err := archivehttp.NewHandlerWithReader(catalog.New(db, objects), objects,
		os.Getenv(cfg.Archive.PublisherTokenEnv), os.Getenv(cfg.Archive.ImporterTokenEnv), os.Getenv(cfg.Archive.ReaderTokenEnv), cfg.Archive.Repositories)
	if err != nil {
		return err
	}
	return server.Serve(ctx, "archive", cfg.Archive.Listen, handler)
}
