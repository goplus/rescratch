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
	"strings"
	"time"

	"github.com/goplus/rescratch/config"
)

func Config(name string, args []string) (config.Config, error) {
	path := os.Getenv("RESCRATCH_CONFIG")
	if path == "" {
		path = "config/rescratch.local.yaml"
	}
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.StringVar(&path, "config", path, "configuration file")
	if err := flags.Parse(args); err != nil {
		return config.Config{}, err
	}
	if flags.NArg() != 0 {
		return config.Config{}, errors.New("unexpected command arguments")
	}
	cfg, err := config.Load(path)
	if err != nil {
		return cfg, fmt.Errorf("configuration could not be loaded: %w", err)
	}
	return cfg, nil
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

func Serve(ctx context.Context, name, address string, handler http.Handler) error {
	server := &http.Server{
		Addr:              address,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second, // JSON 响应上限；文件 handler 改为逐次写入期限。
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return fmt.Errorf("%s HTTP listener failed on %s: %w", name, address, err)
	}
	defer listener.Close()
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	slog.Info(name+" started", "address", listener.Addr().String())
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("%s HTTP server failed on %s: %w", name, address, err)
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
