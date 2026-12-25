package server

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWithHealth(t *testing.T) {
	h := WithHealth(http.NotFoundHandler(), func(context.Context) error { return nil })
	for _, path := range []string{"/health/live", "/health/ready"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("%s = %d", path, w.Code)
		}
	}
	w := httptest.NewRecorder()
	WithHealth(http.NotFoundHandler(), func(context.Context) error { return errors.New("down") }).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("ready = %d", w.Code)
	}
}

func TestHTTPServerLimits(t *testing.T) {
	srv := NewHTTPServer("127.0.0.1:0", nil)
	if srv.IdleTimeout != time.Minute || srv.MaxHeaderBytes != 1<<20 ||
		srv.ReadHeaderTimeout != 5*time.Second || srv.ReadTimeout != 15*time.Second || srv.WriteTimeout != 30*time.Second {
		t.Fatalf("HTTP 服务默认超时或请求头上限有误: %+v", srv)
	}
}

func TestConfigPathPrecedence(t *testing.T) {
	executable := func() (string, error) { return filepath.Join("", "opt", "rescratch", "rescratch-web"), nil }
	for _, tc := range []struct {
		name string
		env  string
		args []string
		want string
	}{
		{"next to executable", "", nil, filepath.Join("opt", "rescratch", "rescratch-web.yaml")},
		{"environment", "deploy/web.yaml", nil, "deploy/web.yaml"},
		{"flag over environment", "deploy/web.yaml", []string{"-config", "test/web.yaml"}, "test/web.yaml"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, err := configPath("rescratch-web", tc.args, func(string) string { return tc.env }, executable)
			if err != nil {
				t.Fatal(err)
			}
			if path != tc.want {
				t.Fatalf("path = %q, want %q", path, tc.want)
			}
		})
	}
}

func TestConfigPathDoesNotDependOnWorkingDirectory(t *testing.T) {
	before, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	path, err := configPath("rescratch-archive", nil, func(string) string { return "" }, func() (string, error) {
		return filepath.Join(before, "_package", "rescratch-archive", "rescratch-archive"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(before, "_package", "rescratch-archive", "rescratch-archive.yaml")
	if path != want {
		t.Fatalf("path = %q, want %q", path, want)
	}
}

func TestConfigPathErrors(t *testing.T) {
	failed := errors.New("executable unavailable")
	if _, err := configPath("rescratch-web", nil, func(string) string { return "" }, func() (string, error) {
		return "", failed
	}); !errors.Is(err, failed) {
		t.Fatalf("executable error = %v", err)
	}
	if _, err := configPath("rescratch-web", []string{"extra"}, func(string) string { return "config.yaml" }, nil); err == nil {
		t.Fatal("extra argument accepted")
	}
	path, err := configPath("rescratch-web", []string{"-config", "explicit.yaml"}, func(string) string { return "" }, func() (string, error) {
		return "", failed
	})
	if err != nil || path != "explicit.yaml" {
		t.Fatalf("explicit configuration depended on executable: %q, %v", path, err)
	}
}

func TestWarnInsecureHTTP(t *testing.T) {
	for _, tc := range []struct {
		name     string
		raw      string
		wantHost string
	}{
		{"remote HTTP", "http://archive.example:8090", "archive.example:8090"},
		{"redacts endpoint secrets", "http://private-user:private-password@archive.example:8090/private-path?token=private-query#private-fragment", "archive.example:8090"},
		{"remote IPv6", "http://[2001:db8::1]:8090", "[2001:db8::1]:8090"},
		{"HTTPS", "https://archive.example:8090", ""},
		{"localhost", "http://localhost:8090", ""},
		{"uppercase localhost", "http://LOCALHOST:8090", ""},
		{"IPv4 loopback", "http://127.0.0.1:8090", ""},
		{"IPv6 loopback", "http://[::1]:8090", ""},
		{"invalid URL", "http://archive.example:%zz", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&output, nil)))
			t.Cleanup(func() { slog.SetDefault(previous) })

			WarnInsecureHTTP("archive", tc.raw)

			got := output.String()
			if tc.wantHost == "" {
				if got != "" {
					t.Fatalf("unexpected warning: %s", got)
				}
				return
			}
			for _, want := range []string{"level=WARN", "service=archive", "http", tc.wantHost} {
				if !strings.Contains(got, want) {
					t.Errorf("warning missing %q: %s", want, got)
				}
			}
			var leaked []string
			for _, secret := range []string{"private-user", "private-password", "private-path", "private-query", "private-fragment"} {
				if strings.Contains(got, secret) {
					leaked = append(leaked, secret)
				}
			}
			if len(leaked) != 0 {
				t.Errorf("warning exposed URL secrets %q: %s", leaked, got)
			}
		})
	}
}
