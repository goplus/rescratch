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
	backfill := len(args) > 0 && args[0] == "backfill"
	var apply bool
	var after int64
	if backfill {
		flags := flag.NewFlagSet("backfill", flag.ContinueOnError)
		flags.BoolVar(&apply, "apply", false, "commit verified projects (default: dry run)")
		flags.Int64Var(&after, "after", 0, "resume after this project ID")
		path := flags.String("config", "", "archive YAML file")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if after < 0 || flags.NArg() != 0 {
			return errors.New("invalid backfill arguments")
		}
		args = nil
		if *path != "" {
			args = []string{"-config", *path}
		}
	}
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
	backend, err := blob.OpenWorkStorage(blob.KodoConfig{
		Bucket: k.Bucket, Region: k.Region, Prefix: k.Prefix, OriginDomain: k.OriginDomain,
		ImageDomain: k.ImageDomain, AssetBucket: k.AssetBucket, AssetDomain: k.AssetDomain,
	}, os.Getenv(k.AccessKeyEnv), os.Getenv(k.SecretKeyEnv))
	if err != nil {
		return fmt.Errorf("open archive storage: %w", err)
	}
	objects := storage.NewObjects(db, backend)
	defer objects.Close()
	catalog := storage.NewWorkCatalog(db, objects)
	if backfill {
		if err := catalog.Backfill(ctx, backend, after, apply); err != nil {
			return err
		}
		slog.Info("archive backfill finished", "apply", apply, "after", after)
		return nil
	}
	handler, err := archivehttp.NewArchive(catalog, objects, storage.Works{DB: db}, backend, os.Getenv(cfg.Auth.PublisherTokenEnv), os.Getenv(cfg.Auth.ReaderTokenEnv))
	if err != nil {
		return err
	}
	return server.Serve(ctx, "archive", cfg.Server.Listen, server.WithHealth(handler, db.PingContext))
}
