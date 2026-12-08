package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"

	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	"github.com/goplus/rescratch/internal/archive/postgres"
	_ "github.com/lib/pq"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	if err := run(ctx, os.Args[1:], os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out io.Writer) error {
	flags := flag.NewFlagSet("rescratch-backfill", flag.ContinueOnError)
	dry := flags.Bool("dry-run", false, "verify objects and roll back database changes")
	dir := flags.String("storage-dir", "", "existing local object directory")
	var kodo blob.KodoConfig
	flags.StringVar(&kodo.Bucket, "storage-kodo-bucket", "", "Kodo bucket")
	flags.StringVar(&kodo.Region, "storage-kodo-region", "", "Kodo region")
	flags.StringVar(&kodo.Prefix, "storage-kodo-prefix", "", "Kodo object prefix")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || (*dir == "") == (kodo.Bucket == "") || (*dir != "" && (kodo.Region != "" || kodo.Prefix != "")) {
		return errors.New("specify one existing object store: --storage-dir or --storage-kodo-bucket/region/prefix")
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is required")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}
	defer db.Close()
	if err = db.PingContext(ctx); err != nil {
		return errors.New("cannot connect to DATABASE_URL")
	}
	var backend archive.Backend
	if *dir != "" {
		info, err := os.Stat(*dir)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return errors.New("storage-dir must be an existing directory")
		}
		backend, err = blob.OpenLocal(*dir)
		if err != nil {
			return err
		}
	} else {
		backend, err = blob.OpenKodo(kodo, os.Getenv("QINIU_ACCESS_KEY"), os.Getenv("QINIU_SECRET_KEY"))
		if err != nil {
			return err
		}
	}
	defer backend.Close()
	stats, err := postgres.NewObjects(postgres.NewSnapshots(db), backend).Backfill(ctx, *dry)
	fmt.Fprintf(out, "dry_run=%t new_commits=%d new_mappings=%d lost=%d bad_hash=%d\n", *dry, stats.Commits, stats.Mappings, stats.Lost, stats.BadHash)
	return err
}
