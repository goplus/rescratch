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
	"syscall"
	"time"

	"github.com/lib/pq"

	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/webserver"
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
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("unexpected command arguments")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	reader, closeReader, err := openReader(ctx, *configPath, *fixture)
	if err != nil {
		return err
	}
	defer closeReader()
	adminAuth, err := administratorAuthorizer()
	if err != nil {
		return err
	}
	handler, err := webserver.NewHandler(reader, *fixture != "", webserver.WithAdminAuthorizer(adminAuth))
	if err != nil {
		return err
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
	cfg, err := config.Load(path)
	if err != nil {
		return nil, nil, fmt.Errorf("configuration could not be loaded: %w", err)
	}
	password, err := cfg.Database.Password()
	if err != nil {
		return nil, nil, err
	}
	// 先校验连接参数；驱动的 URL 解析错误可能含密码，去掉 URL 后再返回原因。
	connector, err := pq.NewConnector(databaseURL(cfg.Database, password))
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return nil, nil, fmt.Errorf("database initialization failed: %w", err)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(cfg.Database.MaxOpenConns)
	db.SetMaxIdleConns(cfg.Database.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.Database.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.Database.ConnMaxIdleTime)
	reader, err := webserver.NewPostgreSQLReader(db)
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
			err = reader.CheckAdmin(check)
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

func databaseURL(cfg config.Database, password string) string {
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(cfg.User, password),
		Host:   net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)),
		Path:   "/" + cfg.Name,
	}
	params := url.Values{
		"sslmode":         {cfg.SSLMode},
		"connect_timeout": {strconv.FormatInt(int64((cfg.ConnectTimeout+time.Second-1)/time.Second), 10)},
		"options":         {"-c default_transaction_read_only=on -c timezone=UTC"},
	}
	if cfg.SSLRootCert != "" {
		params.Set("sslrootcert", cfg.SSLRootCert)
	}
	u.RawQuery = params.Encode()
	return u.String()
}
