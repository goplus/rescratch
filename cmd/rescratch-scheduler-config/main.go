// Command rescratch-scheduler-config 显式发布 Core 调度组和任务类型配置。
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"

	"github.com/goplus/rescratch/config"
	schedulerpg "github.com/goplus/rescratch/internal/scheduler/postgres"
	_ "github.com/lib/pq"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("rescratch-scheduler-config", flag.ContinueOnError)
	path := flags.String("config", "", "Scheduler Core YAML configuration")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *path == "" {
		return errors.New("-config is required")
	}
	c, err := config.LoadScheduler(*path)
	if err != nil {
		return err
	}
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return errors.New("DATABASE_URL is required")
	}
	db, err := sql.Open("postgres", url)
	if err != nil {
		return errors.New("invalid scheduler database configuration")
	}
	defer db.Close()
	if err = db.PingContext(ctx); err != nil {
		return errors.New("cannot connect to scheduler database")
	}
	return schedulerpg.ApplySiteConfig(ctx, db, c)
}
