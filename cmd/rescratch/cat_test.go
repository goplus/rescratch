package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestCatPinnedSource(t *testing.T) {
	source := []byte{0, 255, '\n', 128}
	hash := fmt.Sprintf("%x", sha256.Sum256(source))
	const rev = "@{2026-11-26T08:00:00+08:00}"
	var corrupt atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/projects/100/resolve":
			if accept := r.Header.Get("Accept"); accept != "application/json" {
				t.Errorf("resolve Accept = %q", accept)
			}
			if r.URL.Query().Get("rev") != rev {
				t.Errorf("wrong revision %q", r.URL.RawQuery)
			}
			fmt.Fprintf(w, `{"projectId":100,"historyId":42,"versionId":%q}`, hash)
		case "/api/v1/projects/100/versions/" + hash + "/raw":
			if r.URL.Query().Get("historyId") != "42" {
				t.Errorf("unexpected history selection: %s", r.URL.RawQuery)
			}
			if corrupt.Load() {
				fmt.Fprint(w, "incomplete")
				return
			}
			w.Write(source)
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	args := []string{"cat", "100" + rev, "--api-url", server.URL}
	var out bytes.Buffer
	call := func(extra ...string) error {
		out.Reset()
		return run(context.Background(), append(args, extra...), &out)
	}
	if err := call(); err != nil || !bytes.Equal(out.Bytes(), source) {
		t.Fatalf("stdout %x, %v", out.Bytes(), err)
	}
	if err := call("--json"); err == nil || out.Len() != 0 {
		t.Fatal("JSON without destination succeeded")
	}
	target := filepath.Join(t.TempDir(), "project.sb")
	if err := call("--output", filepath.Join(target, "missing", "project.sb")); err == nil {
		t.Fatal("unexpected success with missing directory")
	}
	if err := call("--output", filepath.Dir(target)); err == nil {
		t.Fatal("unexpected success replacing directory")
	}
	if err := call("--output", target, "--json"); err != nil {
		t.Fatal(err)
	}
	var result struct {
		VersionID, Path string
		ByteSize        int64
	}
	if err := json.Unmarshal(out.Bytes(), &result); err != nil || result.VersionID != hash || result.Path != target || result.ByteSize != int64(len(source)) {
		t.Fatalf("metadata %s", out.Bytes())
	}
	corrupt.Store(true)
	for _, extra := range [][]string{nil, {"--output", target}} {
		if err := call(extra...); err == nil || out.Len() != 0 {
			t.Fatal("published corrupt data")
		}
	}
	data, err := os.ReadFile(target)
	if err != nil || !bytes.Equal(data, source) {
		t.Fatalf("destination changed: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(target))
	if err != nil || len(entries) != 1 {
		t.Fatalf("temporary files left: %v", entries)
	}
}

func TestCatRejectsFailedResponses(t *testing.T) {
	hash := fmt.Sprintf("%x", sha256.Sum256(nil))
	for _, tc := range []struct {
		name          string
		resolveStatus int
		resolveBody   string
		rawStatus     int
	}{
		{"invalid revision", 400, `{"code":"INVALID_REVISION"}`, 0},
		{"wrong project", 200, fmt.Sprintf(`{"projectId":101,"historyId":2,"versionId":%q}`, hash), 0},
		{"invalid JSON", 200, "{", 0},
		{"missing source", 200, fmt.Sprintf(`{"projectId":100,"historyId":2,"versionId":%q}`, hash), 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/v1/projects/100/resolve" {
					w.WriteHeader(tc.resolveStatus)
					fmt.Fprint(w, tc.resolveBody)
					return
				}
				if tc.rawStatus == 0 {
					t.Errorf("unexpected raw request")
					http.NotFound(w, r)
					return
				}
				w.WriteHeader(tc.rawStatus)
			}))
			defer server.Close()
			var out bytes.Buffer
			if err := run(context.Background(), []string{"cat", "100", "--api-url", server.URL}, &out); err == nil || out.Len() != 0 {
				t.Fatalf("unexpected result: %q, %v", out.Bytes(), err)
			}
		})
	}
}
