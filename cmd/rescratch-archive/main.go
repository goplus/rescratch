// Command rescratch-archive serves Scratch works and catalog metadata.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/goplus/rescratch/config"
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
	k := cfg.Storage.Kodo
	backend, err := blob.OpenWorkStorage(blob.KodoConfig{AssetBucket: k.AssetBucket, AssetDomain: k.AssetDomain, HashDomain: k.HashDomain, Bucket: k.Bucket, Region: k.Region, Prefix: k.Prefix}, os.Getenv(k.AccessKeyEnv), os.Getenv(k.SecretKeyEnv))
	if err != nil {
		return fmt.Errorf("open archive storage: %w", err)
	}
	objects := storage.NewObjects(db, backend)
	defer objects.Close()
	handler, err := archivehttp.NewArchive(storage.NewWorkCatalog(db, objects), objects, storage.Works{DB: db}, backend, os.Getenv(cfg.Auth.PublisherTokenEnv), os.Getenv(cfg.Auth.ReaderTokenEnv))
	if err != nil {
		return err
	}
	workerCtx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() { storage.Works{DB: db}.RunVersionCounts(workerCtx, backend) })
	defer func() { cancel(); wg.Wait() }()
	return server.Serve(ctx, "archive", cfg.Server.Listen, server.WithHealth(handler, db.PingContext))
}
