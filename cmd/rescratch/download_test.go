package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestDownloadProgress(t *testing.T) {
	const idle = 500 * time.Millisecond
	for _, mode := range []string{"headers", "stalled", "error-body", "progress", "declared", "chunked", "exact"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch mode {
				case "headers":
					<-r.Context().Done()
				case "stalled":
					fmt.Fprint(w, "x")
					w.(http.Flusher).Flush()
					<-r.Context().Done()
				case "error-body":
					w.WriteHeader(http.StatusServiceUnavailable)
					w.(http.Flusher).Flush()
					<-r.Context().Done()
				case "progress":
					for i := 0; i < 6; i++ {
						fmt.Fprint(w, "x")
						w.(http.Flusher).Flush()
						time.Sleep(idle / 4)
					}
				case "declared":
					fmt.Fprint(w, "1234567")
				case "chunked":
					w.(http.Flusher).Flush()
					fmt.Fprint(w, "1234567")
				case "exact":
					fmt.Fprint(w, "123456")
				}
			}))
			defer server.Close()
			endpoint, _ := url.Parse(server.URL)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var data bytes.Buffer
			n, err := downloadTo(ctx, endpoint, "application/octet-stream", &data, 6, idle)
			switch mode {
			case "headers", "stalled", "error-body":
				if err == nil || ctx.Err() != nil || !strings.Contains(err.Error(), "没有进展") {
					t.Fatalf("idle timeout: %v", err)
				}
			case "declared", "chunked":
				if err == nil || !strings.Contains(err.Error(), "--max-bytes") || data.Len() > 6 || (mode == "declared" && n != 0) {
					t.Fatalf("limit: %d %v", n, err)
				}
			default:
				if err != nil || n != 6 {
					t.Fatalf("expected full download: %d %v", n, err)
				}
			}
		})
	}
}

type writeFunc func([]byte) (int, error)

func (f writeFunc) Write(p []byte) (int, error) { return f(p) }

func TestDownloadSlowLocalWrite(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "done")
	}))
	defer server.Close()
	endpoint, _ := url.Parse(server.URL)
	const idle = 250 * time.Millisecond
	var data bytes.Buffer
	dst := writeFunc(func(p []byte) (int, error) {
		time.Sleep(2 * idle)
		return data.Write(p)
	})
	n, err := downloadTo(context.Background(), endpoint, "application/octet-stream", dst, 10, idle)
	if err != nil || n != 4 || data.String() != "done" {
		t.Fatalf("slow local write: %d bytes, %q, %v", n, data.String(), err)
	}
}

func TestPublishedFileModes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix permission bits")
	}
	dir := t.TempDir()
	control := filepath.Join(dir, "control")
	if err := os.WriteFile(control, nil, 0666); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(control)
	if err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "output")
	for _, existing := range []bool{false, true} {
		want := info.Mode().Perm()
		if existing {
			want = 0640
			if err := os.Chmod(target, want); err != nil {
				t.Fatal(err)
			}
		}
		tmp, err := stageOutput(target)
		if err != nil {
			t.Fatal(err)
		}
		defer tmp.discard()
		if err := tmp.publish(context.Background(), target); err != nil {
			t.Fatal(err)
		}
		got, err := os.Stat(target)
		if err != nil || got.Mode().Perm() != want {
			t.Fatalf("target mode: %v, want %o (%v)", got, want, err)
		}
	}
}

func TestCanceledPublishKeepsTarget(t *testing.T) {
	target := filepath.Join(t.TempDir(), "output")
	if err := os.WriteFile(target, []byte("previous"), 0600); err != nil {
		t.Fatal(err)
	}
	tmp, err := stageOutput(target)
	if err != nil {
		t.Fatal(err)
	}
	defer tmp.discard()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := tmp.publish(ctx, target); !errors.Is(err, context.Canceled) {
		t.Fatalf("publish error: %v", err)
	}
	got, err := os.ReadFile(target)
	if err != nil || string(got) != "previous" {
		t.Fatalf("existing output: %q, %v", got, err)
	}
}
