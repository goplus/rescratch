// Command rescratch-web serves the public Web API backed by a read-only database role.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/postgres"
	"github.com/goplus/rescratch/internal/server"
	"github.com/goplus/rescratch/internal/web/http"
	"github.com/goplus/rescratch/internal/web/query"
	"golang.org/x/sync/errgroup"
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
	cfg, err := server.Config("rescratch-web", args)
	if err != nil {
		return err
	}
	reader, closeReader, err := openReader(ctx, cfg)
	if err != nil {
		return err
	}
	defer closeReader()
	admin, err := administratorAuthorizer(cfg.Web.AdminTokenEnv)
	if err != nil {
		return err
	}
	opts := []web.HandlerOption{web.WithAdminAuthorizer(admin)}
	if cfg.Web.Fixture == "" {
		token := os.Getenv(cfg.Archive.ReaderTokenEnv)
		if token == "" {
			return errors.New("archive reader token is required")
		}
		transport := http.DefaultTransport.(*http.Transport).Clone()
		transport.MaxIdleConnsPerHost = 32
		defer transport.CloseIdleConnections()
		objects := archiveapi.RepositoryClient{Client: &http.Client{Transport: transport}, BaseURL: cfg.Web.ArchiveURL, Token: token}
		reader.Objects = objects
		slog.Info("Web upstreams", "archive_url", cfg.Web.ArchiveURL, "sync_url", cfg.Web.SyncURL)
		server.WarnInsecureHTTP("archive", cfg.Web.ArchiveURL)
		if cfg.Web.SyncURL != "" {
			server.WarnInsecureHTTP("sync", cfg.Web.SyncURL)
			reports, err := web.NewSyncReports(cfg.Web.SyncURL, os.Getenv("RESCRATCH_SYNC_READ_TOKEN"))
			if err != nil {
				return err
			}
			opts = append(opts, web.WithSyncReports(reports))
		}
	}
	handler, err := web.NewHandler(reader, cfg.Web.Fixture != "", opts...)
	if err != nil {
		return err
	}
	if cfg.Web.ContentListen == "" {
		return server.Serve(ctx, "web", cfg.Web.Listen, handler)
	}
	content, err := web.NewContentHandler(reader, cfg.Web.Fixture != "")
	if err != nil {
		return err
	}
	group, serveCtx := errgroup.WithContext(ctx)
	group.Go(func() error { return server.Serve(serveCtx, "web", cfg.Web.Listen, handler) })
	group.Go(func() error { return server.Serve(serveCtx, "content", cfg.Web.ContentListen, content) })
	return group.Wait()
}

func openReader(ctx context.Context, cfg config.Config) (web.Ports, func(), error) {
	if cfg.Web.Fixture != "" {
		reader, err := web.LoadFixture(cfg.Web.Fixture)
		if err != nil {
			return web.Ports{}, nil, err
		}
		slog.Warn("offline fixture mode: responses are not live archive data")
		return web.Ports{ProjectReader: reader}, func() {}, nil
	}
	db, err := postgres.Open(cfg.Database, true)
	if err != nil {
		return web.Ports{}, nil, err
	}
	reader, err := query.New(db)
	if err == nil {
		check, cancel := context.WithTimeout(ctx, cfg.Database.ConnectTimeout)
		defer cancel()
		err = reader.Check(check)
		if err == nil {
			err = reader.CheckHistory(check)
		}
		if err == nil {
			err = reader.CheckExport(check)
		}
		if err == nil {
			if err = reader.CheckArchiveEvents(check); err != nil {
				err = fmt.Errorf("check archive events: %w", err)
			}
		}
	}
	if err != nil {
		_ = db.Close()
		return web.Ports{}, nil, fmt.Errorf("project database is unavailable or mirror schema is not ready: %w", err)
	}
	return web.Ports{ProjectReader: reader, Files: reader, Marker: reader, Exports: reader, ArchiveEvents: reader}, func() { _ = db.Close() }, nil
}

func administratorAuthorizer(env string) (web.AdminAuthorizer, error) {
	token, ok := os.LookupEnv(env)
	if !ok {
		return nil, nil
	}
	return web.NewTokenAuthorizer(token)
}
