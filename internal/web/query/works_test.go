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
	db := testpostgres.New(t, "../../../migrations")
	if _, err := db.Exec("INSERT INTO archive.projects(project_id) VALUES(1)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO archive.project_versions(project_id,version,format,archived_at)
 VALUES(1,decode($1,'hex'),$2,$3),(1,decode($4,'hex'),'scratch3_json',$5)`, v, format, now, prev, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	s := Reader{db: db, Client: api.WorkClient{RepositoryClient: api.RepositoryClient{Client: srv.Client(), BaseURL: srv.URL, Token: "reader"}}}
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
		if f.Data != nil {
			return io.NopCloser(bytes.NewReader(f.Data)), nil
		}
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
	if err != nil || oldPlan.Manifest.Format != "scratch3_json" || len(oldPlan.Files) != 1 || !bytes.Equal(oldPlan.Files[0].Data, previous) || oldPlan.Files[0].DownloadURL != "" {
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
	if _, err = db.Exec(`UPDATE archive.projects SET description='from SQL',author_id=22,remix_root_id=3`); err != nil {
		t.Fatal(err)
	}
	s := Reader{db: db}
	items, err := s.ListProjects(t.Context(), ProjectFilter{Limit: 10, Source: "complete"})
	if err != nil || len(items) != 1 || items[0].VersionCount != 2 || items[0].CurrentVersion == nil || items[0].CurrentVersion.Format != "scratch2_json" {
		t.Fatal(items, err)
	}
	detail, err := s.GetProject(t.Context(), 1)
	if err != nil || detail.CurrentVersion == nil || detail.CurrentVersion.Format != "scratch2_json" || detail.CurrentVersion.AssetCount != 10 || detail.Description == nil || *detail.Description != "from SQL" || *detail.AuthorID != 22 || *detail.RemixRootID != 3 || detail.Metrics != nil {
		t.Fatal(detail, err)
	}
}

func TestProjectCounters(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	_, err := db.Exec(`INSERT INTO archive.projects(project_id,status,last_observed_at,metrics_observed_at,loves,favorites,views,remixes)
 VALUES (1,'active',now(),now(),0,9,42,5),(2,'gone',now(),now(),2,3,4,5),
 (3,'active',now(),now(),NULL,NULL,NULL,NULL),(4,'active',now(),now(),NULL,NULL,0,NULL)`)
	if err != nil {
		t.Fatal(err)
	}
	s := Reader{db: db}
	items, err := s.ListProjects(t.Context(), ProjectFilter{Limit: 10})
	if err != nil || len(items) != 4 || items[0].Metrics == nil || items[1].Metrics != nil || items[2].Metrics != nil {
		t.Fatal(items, err)
	}
	if m := items[3].Metrics; m == nil || m.Views == nil || *m.Views != 0 || m.Remixes != nil {
		t.Fatal(m)
	}
	detail, err := s.GetProject(t.Context(), 1)
	if err != nil || detail.Metrics == nil || detail.Metrics.Loves == nil || *detail.Metrics.Loves != 0 || detail.Metrics.Favorites == nil || *detail.Metrics.Favorites != 9 || detail.Metrics.ObservedAt.IsZero() {
		t.Fatal(detail, err)
	}
	if m := detail.Metrics; m.Views == nil || *m.Views != 42 || m.Remixes == nil || *m.Remixes != 5 {
		t.Fatal(m)
	}
}

func TestWorkHistoryNavigation(t *testing.T) {
	ctx := t.Context()
	at := time.Date(2026, 1, 2, 12, 0, 0, 0, time.UTC)
	older := at.Add(-24 * time.Hour)
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	c := b[:13] + strings.Repeat("c", 51)
	db := testpostgres.New(t, "../../../migrations")
	if _, err := db.Exec(`INSERT INTO archive.projects(project_id) VALUES(1),(2);
 UPDATE archive.projects SET version=decode(repeat('a',64),'hex'),format='scratch3_json',archived_at=now() WHERE project_id=1`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO archive.project_versions(project_id,version,format,archived_at)
 VALUES(1,decode($1,'hex'),'scratch3_json',$4),(1,decode($2,'hex'),'scratch3_json',$5),
 (2,decode($2,'hex'),'scratch3_json',$5),(2,decode($3,'hex'),'scratch3_json',$5)`, a, b, c, older, at); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()
	reader := Reader{db: db, Client: api.WorkClient{RepositoryClient: api.RepositoryClient{Client: srv.Client(), BaseURL: srv.URL, Token: "reader"}}}
	sameTime, err := reader.ListProjectVersions(ctx, 2, HistoryFilter{Limit: 1, BeforeAt: at, BeforeVersion: c})
	if err != nil || len(sameTime) != 1 || sameTime[0].VersionID != b {
		t.Fatal(sameTime, err)
	}
	first, err := reader.ListProjectVersions(ctx, 1, HistoryFilter{Limit: 1})
	if err != nil || len(first) != 1 || first[0].VersionID != b {
		t.Fatal(first, err)
	}
	next, err := reader.ListProjectVersions(ctx, 1, HistoryFilter{Limit: 1, BeforeAt: first[0].ObservedAt, BeforeVersion: first[0].VersionID})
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
		{2, Revision{Prefix: b[:13]}, "", ErrAmbiguousVersion}, {3, Revision{Offset: 1}, "", ErrVersionNotFound},
	} {
		got, err := reader.ResolveRevision(ctx, tc.id, tc.rev)
		if !errors.Is(err, tc.err) || err == nil && got.VersionID != tc.want {
			t.Errorf("%+v: got %+v, %v", tc, got, err)
		}
	}
}

func TestWorkCacheBounds(t *testing.T) {
	var c workCache[string]
	loads := 0
	load := func(key string, size int, ttl time.Duration) {
		t.Helper()
		got, err := c.load(t.Context(), key, 2, ttl, func(context.Context) (string, int, error) { loads++; return key, size, nil })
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
