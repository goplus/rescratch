package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/gitserver"
	"github.com/goplus/rescratch/internal/gitserver/catalog"
	read "github.com/goplus/rescratch/internal/gitserver/catalog/read"
	"github.com/goplus/rescratch/internal/gitserver/storage"
	"github.com/goplus/rescratch/internal/gitserver/web"
	"github.com/lib/pq"
)

func main() {
	if err := run(); err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}
}

func run() error {
	configPath := flag.String("config", "config/rescratch.local.yaml", "configuration file")
	listen := flag.String("listen", "127.0.0.1:8080", "HTTP listen address")
	fixture := flag.String("fixture", "", "explicit offline JSON fixture; bypass database")
	archiveOnly := flag.Bool("archive-only", false, "serve only private Catalog and Storage endpoints")
	storageDir := flag.String("storage-dir", "", "enable local Storage with this object directory")
	storageRepos := flag.String("storage-repos", "", "comma-separated repository IDs allowed by the Storage token")
	allowNewProjects := flag.Bool("allow-new-projects", false, "allow the Storage token to archive newly discovered Scratch projects")
	kodoBucket := flag.String("storage-kodo-bucket", "", "enable Storage using this Kodo bucket")
	kodoRegion := flag.String("storage-kodo-region", "", "Kodo region ID")
	kodoPrefix := flag.String("storage-kodo-prefix", "", "Kodo object prefix reserved for this database")
	syncURL := flag.String("sync-url", "", "private Sync service URL for collection administration")
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("unexpected command arguments")
	}
	storageEnabled := *storageDir != "" || *kodoBucket != ""
	if *allowNewProjects && !storageEnabled {
		return errors.New("-allow-new-projects requires a storage backend")
	}
	if *archiveOnly && !storageEnabled {
		return errors.New("archive-only requires a storage backend")
	}
	if *storageDir != "" && *kodoBucket != "" {
		return errors.New("choose either local Storage or Kodo")
	}
	if *kodoBucket == "" && (*kodoRegion != "" || *kodoPrefix != "") {
		return errors.New("Kodo region and prefix require -storage-kodo-bucket")
	}
	var token string
	var repositories []string
	if storageEnabled {
		host, _, err := net.SplitHostPort(*listen)
		if *fixture != "" || err != nil || (host != "localhost" && !net.ParseIP(host).IsLoopback()) {
			return errors.New("Storage requires PostgreSQL mode and a loopback listen address")
		}
		token = os.Getenv("RESCRATCH_STORAGE_TOKEN")
		if strings.TrimSpace(*storageRepos) != "" {
			repositories = strings.Split(*storageRepos, ",")
			for i, repo := range repositories {
				repositories[i] = strings.TrimSpace(repo)
			}
		}
		if err := storage.ValidateAccessConfig(token, repositories, *allowNewProjects); err != nil {
			return fmt.Errorf("configure Storage: %w", err)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var handler http.Handler = http.NotFoundHandler()
	var objects *storage.Objects
	var internal http.Handler

	if storageEnabled {
		db, _, err := openDatabase(*configPath, false)
		if err != nil {
			return err
		}
		defer db.Close()
		snapshots := storage.NewSnapshots(db)
		if *kodoBucket != "" {
			objects, err = storage.OpenKodoObjects(snapshots, storage.KodoConfig{
				Bucket: *kodoBucket, Region: *kodoRegion, Prefix: *kodoPrefix,
			}, os.Getenv("QINIU_ACCESS_KEY"), os.Getenv("QINIU_SECRET_KEY"))
		} else {
			objects, err = storage.OpenLocalObjects(snapshots, *storageDir)
		}
		if err != nil {
			return fmt.Errorf("open Storage: %w", err)
		}
		defer objects.Close()
		internal, err = gitserver.NewArchiveHandler(catalog.New(db, objects), objects, token, os.Getenv("RESCRATCH_IMPORT_TOKEN"), repositories, *allowNewProjects)
		if err != nil {
			return fmt.Errorf("configure Storage: %w", err)
		}
	}
	if !*archiveOnly {
		reader, closeReader, err := openReader(ctx, *configPath, *fixture)
		if err != nil {
			return err
		}
		defer closeReader()
		adminAuth, err := administratorAuthorizer()
		if err != nil {
			return err
		}
		var syncAdmin webserver.AdminReader
		if *syncURL != "" {
			syncAdmin, err = webserver.NewSyncReports(*syncURL, os.Getenv("RESCRATCH_SYNC_READ_TOKEN"))
			if err != nil {
				return err
			}
		}
		opts := []webserver.HandlerOption{webserver.WithAdminAuthorizer(adminAuth), webserver.WithSyncReports(syncAdmin)}
		if objects != nil {
			opts = append(opts, webserver.WithBlobReader(objects))
		}
		handler, err = webserver.NewHandler(reader, *fixture != "", opts...)
		if err != nil {
			return err
		}
	}

	if internal != nil {
		mux := http.NewServeMux()
		mux.Handle(storage.InternalPrefix, internal)
		mux.Handle(gitserver.CatalogPrefix, internal)
		mux.Handle("/", handler)
		handler = mux
	}
	server := &http.Server{
		Addr:              *listen,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second, // JSON 响应上限；文件 handler 改为逐次写入期限。
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return fmt.Errorf("HTTP listener failed: %w", err)
	}
	defer listener.Close()
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info("Web API started", "address", listener.Addr().String(), "fixture", *fixture != "")
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("HTTP server failed: %w", err)
		}
		return nil
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return fmt.Errorf("HTTP shutdown failed: %w", err)
		}
		return nil
	}
}

func openReader(ctx context.Context, path, fixture string) (webserver.ProjectReader, func(), error) {
	if fixture != "" {
		reader, err := webserver.LoadFixture(fixture)
		if err != nil {
			return nil, nil, err
		}
		slog.Warn("offline fixture mode: responses are not live archive data")
		return reader, func() {}, nil
	}
	db, timeout, err := openDatabase(path, true)
	if err != nil {
		return nil, nil, err
	}
	reader, err := read.New(db)
	if err == nil {
		check, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		err = reader.Check(check)
		if err == nil {
			err = reader.CheckHistory(check)
		}
		if err == nil {
			err = reader.CheckExport(check)
		}
	}
	if err != nil {
		_ = db.Close()
		return nil, nil, fmt.Errorf("project database is unavailable or mirror schema is not ready: %w", err)
	}
	return reader, func() { _ = db.Close() }, nil
}

// 管理 token 仅从部署环境读取；未配置时管理请求拒绝认证。
func administratorAuthorizer() (webserver.AdminAuthorizer, error) {
	token, ok := os.LookupEnv("RESCRATCH_ADMIN_TOKEN")
	if !ok {
		return nil, nil
	}
	return webserver.NewTokenAuthorizer(token)
}

func openDatabase(path string, readOnly bool) (*sql.DB, time.Duration, error) {
	cfg, err := config.Load(path)
	if err != nil {
		return nil, 0, fmt.Errorf("configuration could not be loaded: %w", err)
	}
	password, err := cfg.Database.Password()
	if err != nil {
		return nil, 0, err
	}
	// 先校验连接参数；驱动的 URL 解析错误可能含密码，去掉 URL 后再返回原因。
	connector, err := pq.NewConnector(databaseURL(cfg.Database, password, readOnly))
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return nil, 0, fmt.Errorf("database initialization failed: %w", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(cfg.Database.MaxOpenConns)
	db.SetMaxIdleConns(cfg.Database.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.Database.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.Database.ConnMaxIdleTime)
	return db, cfg.Database.ConnectTimeout, nil
}

func databaseURL(cfg config.Database, password string, readOnly bool) string {
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.User, password),
		Host:   net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:   "/" + cfg.Name,
	}
	params := url.Values{
		"sslmode":         {cfg.SSLMode},
		"connect_timeout": {strconv.FormatInt(int64((cfg.ConnectTimeout+time.Second-1)/time.Second), 10)},
		"options":         {"-c timezone=UTC"},
	}
	if readOnly {
		params.Set("options", "-c default_transaction_read_only=on -c timezone=UTC")
	}
	if cfg.SSLRootCert != "" {
		params.Set("sslrootcert", cfg.SSLRootCert)
	}
	u.RawQuery = params.Encode()
	return u.String()
}
