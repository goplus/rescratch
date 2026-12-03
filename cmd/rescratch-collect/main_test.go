package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/collection"
	"github.com/goplus/rescratch/internal/storage"
	"github.com/goplus/rescratch/model"
)

type testTransport func(*http.Request) (*http.Response, error)

func (f testTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestStartResumeAndRepeat(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires disposable PostgreSQL")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	name := "collect_" + uuid.NewString()[:8]
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec("DROP DATABASE " + name); err != nil {
			t.Error(err)
		}
	}()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal("invalid test database URL")
	}
	u.Path = "/" + name
	t.Setenv("RESCRATCH_DATABASE_URL", u.String())
	db, err := sql.Open("postgres", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	files, err := filepath.Glob("../../migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		b, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(string(b)); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	obj, err := storage.OpenLocalObjects(storage.NewSnapshots(db), dir)
	if err != nil {
		t.Fatal(err)
	}
	defer obj.Close()
	manifest := "../../config/m1-project-ids.txt"
	raw, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	id := strings.Fields(string(raw))[0]
	token := uuid.NewString()
	t.Setenv("RESCRATCH_STORAGE_TOKEN", token)
	handler, err := storage.NewHandler(obj, token, []string{"scratch-" + id})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewTLSServer(handler)
	defer srv.Close()
	baseline := collection.HourlyBaseline{}
	for _, k := range []model.EndpointKind{"metadata", "project_file", "asset", "asset_backup", "thumbnail"} {
		hours := make([]int64, 24)
		for i := range hours {
			hours[i] = 10000
		}
		baseline[k] = hours
	}
	b, err := json.Marshal(baselineConfig{1000, baseline})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "baseline.json")
	if err = os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"-manifest", manifest, "-checksum", "../../config/m1-project-ids.sha256", "-baseline", path, "-storage-url", srv.URL, "-thumbnail-dir", dir, "-contact", "fixture", "-workers", "2"}
	var thumbnail bytes.Buffer
	if err = png.Encode(&thumbnail, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	transport := srv.Client().Transport
	first, cancel := context.WithCancel(t.Context())
	defer cancel()
	var once sync.Once
	client := &http.Client{Transport: testTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == srv.Listener.Addr().String() {
			return transport.RoundTrip(r)
		}
		if r.UserAgent() != "rescratch (fixture)" {
			t.Errorf("unexpected user agent")
		}
		once.Do(cancel)
		status := 200
		var body string
		switch r.URL.Host {
		case "api.scratch.mit.edu":
			if strings.HasSuffix(r.URL.Path, "/"+id) {
				body = fmt.Sprintf(`{"id":%s,"public":true,"history":{"modified":"2025-01-01T00:00:00Z"}}`, id)
			} else {
				status = 404
			}
		case "projects.scratch.mit.edu":
			body = `{"targets":[]}`
		case "uploads.scratch.mit.edu":
			body = thumbnail.String()
		default:
			return nil, fmt.Errorf("unexpected upstream host %s", r.URL.Host)
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
	})}
	var out bytes.Buffer
	err = run(first, args, &out, client)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("interruption: %v", err)
	}
	runID := strings.TrimSpace(out.String())
	if _, err = uuid.Parse(runID); err != nil {
		t.Fatal("missing run ID")
	}
	if err = run(t.Context(), append(args, "-resume", runID), io.Discard, client); err != nil {
		t.Fatal(err)
	}
	for round := 1; round <= 2; round++ {
		if round == 2 {
			out.Reset()
			if err = run(t.Context(), args, &out, client); err != nil {
				t.Fatal(err)
			}
			runID = strings.TrimSpace(out.String())
		}
		var complete, unavailable int
		if err = db.QueryRow("SELECT count(*) FILTER(WHERE status='complete'),count(*) FILTER(WHERE status='inaccessible') FROM mirror.collection_run_results WHERE run_id=$1", runID).Scan(&complete, &unavailable); err != nil || complete != 1 || unavailable != 999 {
			t.Fatalf("round %d statuses %d/%d: %v", round, complete, unavailable, err)
		}
		if round == 2 {
			var endpoints string
			if err = db.QueryRow("SELECT string_agg(endpoint_kind,',') FROM mirror.request_attempts WHERE run_id=$1 AND project_id=$2", runID, id).Scan(&endpoints); err != nil || endpoints != "metadata" {
				t.Fatalf("unchanged requests: %q %v", endpoints, err)
			}
		}
		t.Log("round", strconv.Itoa(round), runID)
	}
}
