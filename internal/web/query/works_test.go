package query

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/testpostgres"
	pack "github.com/goplus/rescratch/internal/web/export"
)

func TestWorkExport(t *testing.T) {
	for _, format := range []string{"scratch3_json", "scratch2_json", "sb2_zip", "scratch1_binary"} {
		t.Run(format, func(t *testing.T) { testWorkExport(t, format) })
	}
}

func testWorkExport(t *testing.T, format string) {
	ctx := t.Context()
	asset := []byte("<svg/>")
	name := fmt.Sprintf("%x.svg", md5.Sum(asset))
	source := []byte(fmt.Sprintf(`{"targets":[{"costumes":[{"md5ext":%q},{"md5ext":%q}]}]}`, name, name))
	embedded := false
	switch format {
	case "scratch2_json":
		source = []byte(fmt.Sprintf(`{"objName":"Stage","costumes":[{"baseLayerMD5":%q}]}`, name))
	case "sb2_zip":
		raw, err := os.ReadFile("../../../testdata/m1/scratch/project.sb2")
		if err != nil {
			t.Fatal(err)
		}
		source, embedded = raw, true
	case "scratch1_binary":
		source, embedded = []byte("ScratchV01fixture"), true
	}
	v := fmt.Sprintf("%x", sha256.Sum256(source))
	previous := []byte(`{"targets":[{"isStage":true}]}`)
	prev := fmt.Sprintf("%x", sha256.Sum256(previous))
	now := time.Now().UTC()
	objects := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("service token sent to object storage")
		}
		if r.URL.Path == "/previous" {
			w.Write(previous)
		} else if r.URL.Path == "/source" {
			w.Write(source)
		} else {
			w.Write(asset)
		}
	}))
	defer objects.Close()
	old := workHTTP
	workHTTP = objects.Client()
	defer func() { workHTTP = old }()
	missing := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc := json.NewEncoder(w)
		switch r.URL.Path {
		case api.WorksPath + "1/versions":
			if r.URL.Query().Get("marker") == "" {
				// A Kodo page containing only metadata must not truncate history.
				enc.Encode(api.VersionPage{Marker: "after-metadata"})
				return
			}
			if r.URL.Query().Get("marker") != "after-metadata" {
				t.Error(r.URL)
			}
			enc.Encode(api.VersionPage{Versions: []api.WorkVersion{{Version: prev, Uploaded: now.Add(-time.Hour)}, {Version: v, Uploaded: now}}})
		case api.WorksPath + "1/versions/" + prev:
			enc.Encode(api.WorkFile{Format: "scratch3_json", URL: objects.URL + "/previous", Size: int64(len(previous)), Uploaded: now.Add(-time.Hour)})
		case api.WorksPath + "1/versions/" + v:
			enc.Encode(api.WorkFile{Format: format, URL: objects.URL + "/source", Size: int64(len(source)), Uploaded: now})
		case api.WorksPath + "1/files":
			if embedded {
				t.Error("embedded project requested external assets")
			}
			var names []string
			if json.NewDecoder(r.Body).Decode(&names) != nil || len(names) != 1 || names[0] != name {
				t.Error(names)
			}
			files := map[string]api.WorkFile{}
			if !missing {
				files[name] = api.WorkFile{URL: objects.URL + "/asset", Size: int64(len(asset))}
			}
			enc.Encode(files)
		default:
			t.Error(r.URL)
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	s := Reader{Client: api.WorkClient{RepositoryClient: api.RepositoryClient{Client: srv.Client(), BaseURL: srv.URL, Token: "reader"}}}
	plan, err := s.GetExportPlan(ctx, 1, v[:12], 0)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Manifest.Format != format {
		t.Fatal(plan.Manifest.Format)
	}
	ref, err := s.GetVersionSource(ctx, 1, v, 0)
	if err != nil || ref.Format != format {
		t.Fatal(ref, err)
	}
	bundle, err := pack.Prepare(plan)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	err = bundle.WriteScratch(ctx, &buf, func(ctx context.Context, f pack.File) (io.ReadCloser, error) {
		return OpenWorkFile(ctx, f.DownloadURL, f.ByteSize)
	})
	if err != nil {
		t.Fatal(err)
	}
	if embedded {
		if !bytes.Equal(buf.Bytes(), source) {
			t.Fatal("original bytes changed")
		}
		return
	}
	z, err := zip.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil || len(z.File) != 2 {
		t.Fatal(err)
	}
	expected := map[string][]byte{"project.json": source, name: asset}
	if format == "scratch2_json" {
		expected = map[string][]byte{"0.svg": asset}
	}
	for _, file := range z.File {
		f, err := file.Open()
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(f)
		f.Close()
		if format == "scratch2_json" && file.Name == "project.json" {
			if err != nil || !json.Valid(data) || !bytes.Contains(data, []byte(`"baseLayerMD5":"0.svg"`)) {
				t.Fatal(string(data), err)
			}
			continue
		}
		if err != nil || !bytes.Equal(data, expected[file.Name]) {
			t.Fatal(file.Name, err)
		}
	}
	older, err := s.ResolveRevision(ctx, 1, Revision{Offset: 1})
	if err != nil || older.VersionID != prev {
		t.Fatal(older, err)
	}
	oldPlan, err := s.GetExportPlan(ctx, 1, prev[:12], older.HistoryID)
	if err != nil || oldPlan.Manifest.Format != "scratch3_json" || len(oldPlan.Files) != 1 || oldPlan.Files[0].DownloadURL != objects.URL+"/previous" {
		t.Fatal(oldPlan, err)
	}
	missing = true
	detail, err := s.GetVersion(ctx, 1, v, 0)
	if err != nil || detail.Version.Complete || len(detail.MissingAssets) != 1 {
		t.Fatal(detail, err)
	}
}

func TestWorkList(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	_, err := db.Exec(`INSERT INTO archive.projects(project_id,format,version,archived_at,asset_count,version_count) VALUES(1,'scratch2_json',decode(repeat('ab',32),'hex'),now(),10,2)`)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/v1/catalog/projects/1/metadata" || r.Header.Get("Authorization") != "Bearer reader" {
			t.Error(r.URL)
		}
		fmt.Fprint(w, `{"id":1,"public":true,"description":"from Kodo","stats":{"views":42}}`)
	}))
	defer server.Close()
	s := Reader{db: db, Client: api.WorkClient{RepositoryClient: api.RepositoryClient{BaseURL: server.URL, Client: server.Client(), Token: "reader"}}}
	items, err := s.ListProjects(t.Context(), ProjectFilter{Limit: 10, Source: "complete"})
	if err != nil || len(items) != 1 || items[0].VersionCount != 2 || items[0].CurrentVersion == nil || items[0].CurrentVersion.Format != "scratch2_json" {
		t.Fatal(items, err)
	}
	detail, err := s.GetProject(t.Context(), 1)
	if err != nil || detail.CurrentVersion == nil || detail.CurrentVersion.Format != "scratch2_json" || detail.CurrentVersion.AssetCount != 10 || detail.Description == nil || *detail.Description != "from Kodo" || detail.Metrics == nil || *detail.Metrics.Views != 42 {
		t.Fatal(detail, err)
	}
}

func TestWorkHistoryNavigation(t *testing.T) {
	ctx := t.Context()
	at := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	older := at.Add(-24 * time.Hour)
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	c := b[:13] + strings.Repeat("c", 51)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc := json.NewEncoder(w)
		switch r.URL.Path {
		case api.WorksPath + "1":
			// The current pointer can move back to an earlier upload.
			enc.Encode(api.Work{ID: 1, Version: a})
		case api.WorksPath + "2":
			enc.Encode(api.Work{ID: 2, Version: b, SourceMissing: true})
		case api.WorksPath + "1/versions":
			enc.Encode(api.VersionPage{Versions: []api.WorkVersion{{Version: a, Uploaded: older}, {Version: b, Uploaded: at}}})
		case api.WorksPath + "2/versions":
			enc.Encode(api.VersionPage{Versions: []api.WorkVersion{{Version: b, Uploaded: at}, {Version: c, Uploaded: older}}})
		case api.WorksPath + "3/versions":
			enc.Encode(api.VersionPage{Marker: "stuck"})
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	reader := Reader{Client: api.WorkClient{RepositoryClient: api.RepositoryClient{Client: srv.Client(), BaseURL: srv.URL, Token: "reader"}}}
	first, err := reader.ListProjectVersions(ctx, 1, HistoryFilter{Limit: 1})
	if err != nil || len(first) != 1 || first[0].VersionID != b {
		t.Fatal(first, err)
	}
	next, err := reader.ListProjectVersions(ctx, 1, HistoryFilter{Limit: 1, BeforeAt: first[0].ObservedAt, BeforeObservationID: first[0].ObservationID})
	if err != nil || len(next) != 1 || next[0].VersionID != a {
		t.Fatal(next, err)
	}
	day, err := reader.ListProjectVersions(ctx, 1, HistoryFilter{Limit: 10, Date: "2026-01-02"})
	if err != nil || len(day) != 1 || day[0].VersionID != b {
		t.Fatal(day, err)
	}
	event, err := reader.GetHistoryEvent(ctx, 1, next[0].HistoryID)
	if err != nil || event.Event.VersionID != a || !event.Event.ObservedAt.Equal(older) {
		t.Fatal(event, err)
	}
	if _, err := reader.GetHistoryEvent(ctx, 1, 0); !errors.Is(err, ErrHistoryNotFound) {
		t.Fatal(err)
	}
	if _, err := reader.GetHistoryEvent(ctx, 2, first[0].HistoryID); !errors.Is(err, ErrAmbiguousVersion) {
		t.Fatal(err)
	}
	if _, err := reader.GetVersionSource(ctx, 1, a, first[0].HistoryID); !errors.Is(err, ErrHistoryNotFound) {
		t.Fatal(err)
	}
	if _, err := reader.GetVersionSource(ctx, 1, b, 0); !errors.Is(err, ErrVersionNotFound) {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id   int64
		rev  Revision
		want string
		err  error
	}{
		{1, Revision{}, a, nil}, {1, Revision{At: &at}, b, nil}, {1, Revision{At: &older}, a, nil},
		{1, Revision{Offset: 1}, a, nil}, {1, Revision{Offset: 2}, "", ErrVersionNotFound},
		{1, Revision{Prefix: b[:12]}, b, nil}, {2, Revision{}, "", ErrVersionNotFound},
		{2, Revision{Prefix: b[:13]}, "", ErrAmbiguousVersion}, {3, Revision{Offset: 1}, "", ErrStorageUnavailable},
	} {
		got, err := reader.ResolveRevision(ctx, tc.id, tc.rev)
		if !errors.Is(err, tc.err) || err == nil && got.VersionID != tc.want {
			t.Errorf("%+v: got %+v, %v", tc, got, err)
		}
	}
}

func TestWorkHistoryCacheRevision(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	if _, err := db.Exec("INSERT INTO archive.projects(project_id) VALUES(1)"); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	a, b, c := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		page := api.VersionPage{}
		switch r.URL.Query().Get("marker") {
		case "":
			page.Marker = "next"
			page.Versions = []api.WorkVersion{{Version: a, Uploaded: time.Unix(1, 0)}}
		case "next":
			page.Versions = []api.WorkVersion{{Version: b, Uploaded: time.Unix(2, 0)}}
			if calls.Load() > 2 {
				page.Versions = append(page.Versions, api.WorkVersion{Version: c, Uploaded: time.Unix(3, 0)})
			}
		default:
			t.Error(r.URL)
		}
		json.NewEncoder(w).Encode(page)
	}))
	defer srv.Close()
	s := Reader{db: db, Client: api.WorkClient{RepositoryClient: api.RepositoryClient{Client: srv.Client(), BaseURL: srv.URL, Token: "reader"}}}
	first, err := s.ListProjectVersions(t.Context(), 1, HistoryFilter{Limit: 1})
	if err != nil || len(first) != 1 || first[0].VersionID != b {
		t.Fatal(first, err)
	}
	next, err := s.ListProjectVersions(t.Context(), 1, HistoryFilter{Limit: 1, BeforeAt: first[0].ObservedAt, BeforeObservationID: first[0].ObservationID})
	if err != nil || len(next) != 1 || next[0].VersionID != a || calls.Load() != 2 {
		t.Fatal(next, err, calls.Load())
	}
	if _, err = db.Exec("UPDATE archive.projects SET revision=revision+1 WHERE project_id=1"); err != nil {
		t.Fatal(err)
	}
	latest, err := s.ListProjectVersions(t.Context(), 1, HistoryFilter{Limit: 1})
	if err != nil || len(latest) != 1 || latest[0].VersionID != c || calls.Load() != 4 {
		t.Fatal(latest, err, calls.Load())
	}
}

func TestWorkCacheBounds(t *testing.T) {
	var c workCache[string]
	loads := 0
	load := func(key string, size int, ttl time.Duration) {
		t.Helper()
		got, err := c.load(t.Context(), key, 2, ttl, func() (string, int, error) { loads++; return key, size, nil })
		if err != nil || got != key {
			t.Fatal(got, err)
		}
	}
	load("a", 1, time.Minute)
	load("a", 1, time.Minute)
	load("b", 2, time.Minute)
	load("a", 1, 0)
	load("a", 1, time.Minute)
	load("large", 3, time.Minute)
	load("large", 3, time.Minute)
	if loads != 6 || c.used != 1 {
		t.Fatal(loads, c.used)
	}
}
