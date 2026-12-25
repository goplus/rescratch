// Package server supplies the common configuration entry point and HTTP lifecycle.
package server

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func Config[T any](name string, args []string, load func(string) (T, error)) (T, error) {
	path, err := configPath(name, args, os.Getenv, os.Executable)
	if err != nil {
		var zero T
		return zero, err
	}
	cfg, err := load(path)
	if err != nil {
		return cfg, fmt.Errorf("configuration could not be loaded: %w", err)
	}
	return cfg, nil
}

func configPath(name string, args []string, getenv func(string) string, executable func() (string, error)) (string, error) {
	path := getenv("RESCRATCH_CONFIG")
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.StringVar(&path, "config", path, "configuration file")
	if err := flags.Parse(args); err != nil {
		return "", err
	}
	if flags.NArg() != 0 {
		return "", errors.New("unexpected command arguments")
	}
	if path == "" {
		program, err := executable()
		if err != nil {
			return "", fmt.Errorf("locate executable: %w", err)
		}
		path = filepath.Join(filepath.Dir(program), name+".yaml")
	}
	return path, nil
}

// WarnInsecureHTTP reports a non-loopback private endpoint configured without TLS.
func WarnInsecureHTTP(name, raw string) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" {
		return
	}
	host := strings.ToLower(u.Hostname())
	if host == "localhost" || net.ParseIP(host).IsLoopback() {
		return
	}
	slog.Warn("private endpoint uses plain HTTP", "service", name, "url", u.Scheme+"://"+u.Host)
}

// NewHTTPServer 统一设置常驻服务的超时和请求头上限。
func NewHTTPServer(address string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              address,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second, // JSON 响应上限；文件 handler 改为逐次写入期限。
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
}

// WithHealth exposes process liveness and dependency readiness outside private authentication.
// A nil ready function means the process itself is the only readiness dependency.
func WithHealth(next http.Handler, ready func(context.Context) error) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		if ready != nil {
			ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			defer cancel()
			if err := ready(ctx); err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("/", next)
	return mux
}

func Serve(ctx context.Context, name, address string, handler http.Handler) error {
	server := NewHTTPServer(address, handler)
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return fmt.Errorf("%s HTTP listener failed on %s: %w", name, address, err)
	}
	defer listener.Close()
	return serveHTTP(ctx, name, listener, server)
}

// ServeListener 允许调用方先占用监听端口，再接管调度权。
func ServeListener(ctx context.Context, name string, listener net.Listener, handler http.Handler) error {
	return serveHTTP(ctx, name, listener, NewHTTPServer(listener.Addr().String(), handler))
}

func serveHTTP(ctx context.Context, name string, listener net.Listener, server *http.Server) error {
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info(name+" started", "address", listener.Addr().String())
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("%s HTTP server failed on %s: %w", name, server.Addr, err)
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
