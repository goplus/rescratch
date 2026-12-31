package executorarchive_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/archive"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/executor/collect"
	"github.com/goplus/rescratch/internal/executor/upstream"
	"github.com/goplus/rescratch/internal/testpostgres"
)

type directFixture struct {
	fixtureObjects
	mirror   bool
	endpoint string
	uploads  atomic.Int32
	fetched  atomic.Bool
	lost     atomic.Bool
}

func (f *directFixture) Sources(ctx context.Context, rows []api.Work) (map[int64]bool, error) {
	return map[int64]bool{1: !f.lost.Load()}, nil
}
func (f *directFixture) Asset(ctx context.Context, name string, fetch bool) error {
	if name != executorAsset {
		return fmt.Errorf("unexpected asset")
	}
	if fetch {
		f.fetched.Store(true)
	}
	if f.mirror {
		return fs.ErrNotExist
	}
	return nil
}
func (f *directFixture) PrepareSource(context.Context, int64, api.SourceIntent) (api.UploadGrant, error) {
	return api.UploadGrant{State: "upload", ID: uuid.NewString(), Key: "pending", Endpoint: f.endpoint, Token: "one-file"}, nil
}
func (f *directFixture) StoreSource(ctx context.Context, id int64, in api.WorkCommit) error {
	if in.Upload == "" {
		return fmt.Errorf("source not uploaded")
	}
	f.lost.Store(false)
	return f.fixtureObjects.StoreSource(ctx, id, in)
}
func TestWorkDirectSourceOnly(t *testing.T) {
	for _, tc := range []struct {
		format   string
		source   []byte
		external bool
	}{
		{"scratch1_binary", []byte("ScratchV02fixture"), false},
		{"sb2_zip", scratchFixture(t, "project.sb2"), false},
		{"scratch2_json", []byte(`{"objName":"Stage","children":[{"objName":"Sprite","costumes":[{"baseLayerMD5":"` + executorAsset + `"}]}]}`), true},
		{"scratch3_json", scratchFixture(t, "project-a.json"), true},
	} {
		t.Run(tc.format, func(t *testing.T) { testWorkDirectSource(t, tc.format, tc.source, tc.external, false) })
	}
}

func testWorkDirectSource(t *testing.T, format string, source []byte, external, mirror bool) {
	db := testpostgres.New(t, "../../../migrations")
	f := &directFixture{mirror: mirror, fixtureObjects: fixtureObjects{&executionFixture{}}}

	scratch := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metadata/1":
			fmt.Fprint(w, `{"id":1,"public":true,"title":"hello"}`)
		case "/project/1":
			w.Write(source)
		case "/":
			if f.fetched.Load() != (external && !mirror) || r.Method != "POST" || r.FormValue("key") != "pending" || r.FormValue("token") != "one-file" || r.Header.Get("Authorization") != "" {
				t.Error("invalid upload or order")
			}
			file, _, err := r.FormFile("file")
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			defer file.Close()
			data, err := io.ReadAll(file)
			if err != nil || !bytes.Equal(data, source) {
				t.Error("unexpected file")
			}
			f.uploads.Add(1)
		default:
			t.Errorf("unexpected executor request: %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer scratch.Close()
	f.endpoint = scratch.URL
	h, err := archivehttp.NewWorks(storage.Works{DB: db}, f, "publisher", "reader")
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	c := collect.WorkCollector{
		Archive: api.WorkClient{RepositoryClient: api.RepositoryClient{Client: srv.Client(), BaseURL: srv.URL, Token: "publisher"}},
		Upload:  scratch.Client(),
		Scratch: upstream.New(upstream.Config{Client: scratch.Client(), Gate: upstreamGate(t), Attempts: 1, MaxBytes: 1 << 20, Backoff: time.Millisecond, Endpoints: upstream.Endpoints{Metadata: scratch.URL + "/metadata", Project: scratch.URL + "/project", ProjectHost: "127.0.0.1"}}, func(context.Context, upstream.RequestAttempt) error { return nil }),
	}
	wantStatus := "COMPLETE"
	if mirror && external {
		wantStatus = "ON_DEMAND"
	}
	for _, op := range []string{"first", "first", "again"} {
		w, err := c.Collect(t.Context(), upstream.RequestKey{Run: uuid.New(), Project: 1}, op, "", nil)
		if err != nil || w.Format != format || w.Revision != 1 || w.Status() != wantStatus || w.Version != objectOf(source).SHA256 {
			t.Fatal(w, err)
		}
	}
	check := api.WorkClient{RepositoryClient: api.RepositoryClient{Client: srv.Client(), BaseURL: srv.URL, Token: "reader"}}
	if _, err := check.Ensure(t.Context(), 1); err == nil {
		t.Fatal("read token could write")
	}
	if mirror {
		states, err := (api.Client{Repository: check.RepositoryClient}).CurrentVersions(t.Context(), []int64{1})
		if err != nil || states[0].Current == nil || !states[0].Current.OnDemand || states[0].Current.Complete {
			t.Fatal(states, err)
		}
		if img, err := check.Image(t.Context(), 1, "avatar"); err != nil || !img.OnDemand || img.URL != "https://image.test/avatar" {
			t.Fatal(img, err)
		}
	}
	if external {
		for version, want := range map[string]bool{objectOf(source).SHA256: !mirror, strings.Repeat("b", 64): false} {
			if got, err := check.HasAsset(t.Context(), 1, version, executorAsset); err != nil || got != want {
				t.Fatal(version, got, err)
			}
		}
		if got, err := check.HasAsset(t.Context(), 1, objectOf(source).SHA256, strings.Repeat("f", 32)+".svg"); err != nil || got {
			t.Fatal("unrelated asset", err)
		}
	}
	if f.uploads.Load() != 1 {
		t.Fatal(f.uploads.Load())
	}
	f.lost.Store(true)
	restored, err := c.Collect(t.Context(), upstream.RequestKey{Run: uuid.New(), Project: 1}, "restore", objectOf(source).SHA256, nil)
	if err != nil || f.lost.Load() || f.uploads.Load() != 2 || restored.Version != objectOf(source).SHA256 {
		t.Fatal(restored, err, f.uploads.Load())
	}
	var count int
	if err := db.QueryRow("SELECT (SELECT count(*) FROM mirror.project_versions)+(SELECT count(*) FROM mirror.repository_objects)+(SELECT count(*) FROM mirror.project_version_assets)").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}

func TestWorkMetadataHistory(t *testing.T) {
	f := newExecutionFixture(t)
	ctx := t.Context()
	c := f.reader
	c.Repository.Token = "publisher"
	reader := api.WorkClient{RepositoryClient: f.reader.Repository}
	publish := func(key string, day, views int) api.Receipt {
		t.Helper()
		body := fmt.Sprintf(`{"repoId":"scratch-101","observedAt":"2026-01-%02dT00:00:00Z","result":"metadata","collectionStatus":"metadata","metadata":{"id":101,"public":true,"title":"sample %d","description":"indexed description"},"metrics":{"views":%d,"loves":%[3]d,"favorites":0,"remixes":10}}`, day, day, views)
		receipt, err := c.Publish(ctx, 101, key, []byte(body))
		if err != nil || receipt.ObservationID == nil {
			t.Fatal(receipt, err)
		}
		return receipt
	}
	first := publish("one", 1, 10)
	if retry := publish("one", 1, 10); *retry.ObservationID != *first.ObservationID {
		t.Fatal("lost receipt")
	}
	s := storage.Works{DB: f.db}
	in := api.WorkCommit{Operation: "once", Title: "sample 1", SourceIntent: api.SourceIntent{Format: "scratch3_json", Version: strings.Repeat("a", 64), Size: 42}}
	if _, err := s.Save(ctx, 101, in, map[string]string{}); err != nil {
		t.Fatal(err)
	}
	in.Revision = 1
	in.Operation = "stale"
	publish("three", 3, 33)
	publish("same-title", 3, 33)
	if _, err := s.Save(ctx, 101, in, map[string]string{}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("stale archive overwrote newer metadata: %v", err)
	}
	publish("two", 2, 20)
	m, err := reader.LatestMetadata(ctx, 101)
	if err != nil || m.Stats.Views == nil || *m.Stats.Views != 33 || m.Description == nil || *m.Description != "indexed description" || *m.Stats.Remixes != 10 {
		t.Fatal(m, err)
	}
	current, err := s.Get(ctx, 101)
	if err != nil || current.Revision != 2 || current.Version != in.Version || current.Title != "sample 3" {
		t.Fatal(current, err)
	}
	var description string
	var count int
	if err := f.db.QueryRow("SELECT description,version_count FROM archive.projects WHERE project_id=101").Scan(&description, &count); err != nil || description != "indexed description" || count != 1 {
		t.Fatal(description, count, err)
	}
	var valid bool
	if err := f.db.QueryRow("SELECT views=33 AND loves=33 AND favorites=0 AND remixes=10 AND metrics_observed_at=last_observed_at FROM archive.projects WHERE project_id=101").Scan(&valid); err != nil || !valid {
		t.Fatal(valid, err)
	}
	var snapshots, legacy, duplicated int
	err = f.db.QueryRow(`SELECT count(distinct attributes#>>'{snapshot,key}'),
 (SELECT count(*) FROM mirror.project_attribute_history)+(SELECT count(*) FROM mirror.project_metric_history)
 +(SELECT count(*) FROM mirror.raw_metadata_snapshots)+(SELECT count(*) FROM mirror.repository_objects),
 count(*) FILTER(WHERE attributes ? 'description' OR metrics ? 'remixes' OR NOT metrics ? 'views')
 FROM mirror.observations WHERE project_id=101`).Scan(&snapshots, &legacy, &duplicated)
	if err != nil || snapshots != 3 || legacy != 0 || duplicated != 0 {
		t.Fatal(snapshots, legacy, duplicated, err)
	}
	if f.authorCalls.Load() != 0 {
		t.Fatal("unexpected author lookup")
	}
}

// The fixture reports an existing source. TestWorkDirectSourceOnly covers multipart uploads.
func TestExampleWorks(t *testing.T) {
	for _, mode := range []string{"0", "1", "two"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("MIRROR_DEMO", mode)
			f := newExecutionFixtureMode(t, mode == "1")
			srv := httptest.NewServer(f.handler)
			defer srv.Close()
			for range 2 {
				cmd := exec.CommandContext(t.Context(), "bash", "../../../examples/archive/publish.sh")
				if mode == "two" {
					cmd = exec.CommandContext(t.Context(), "python3", "../../../web/e2e/collection_status_publish.py", srv.URL)
				}
				cmd.Env = append(os.Environ(), "ARCHIVE_URL="+srv.URL, "PROJECT_ID=84002", "RESCRATCH_STORAGE_TOKEN=publisher", "RESCRATCH_READ_TOKEN=reader")
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("%s: %v", out, err)
				}
			}
		})
	}
}

func TestWorkMetadataRollback(t *testing.T) {
	f := newExecutionFixture(t)
	c := f.reader
	c.Repository.Token = "publisher"
	ctx := t.Context()
	const body = `{"repoId":"scratch-101","observedAt":"2026-01-01T00:00:00Z","result":"metadata","collectionStatus":"metadata","metadata":{"id":101,"public":true,"title":"sample"},"metrics":{"views":1}}`
	if _, err := f.db.Exec("ALTER TABLE mirror.catalog_publication_operations ADD CONSTRAINT simulate_failure CHECK(publication_id <> 'rollback')"); err != nil {
		t.Fatal(err)
	}
	for key, raw := range map[string]string{"rollback": body, "private": strings.Replace(body, "true", "false", 1), "negative": strings.Replace(body, `"views":1`, `"views":-1`, 1)} {
		if _, err := c.Publish(ctx, 101, key, []byte(raw)); err == nil {
			t.Fatalf("%s unexpectedly succeeded", key)
		}
	}
	var count int
	if err := f.db.QueryRow(`SELECT (SELECT count(*) FROM archive.projects WHERE project_id=101)+(SELECT count(*) FROM mirror.observations WHERE project_id=101)+(SELECT count(*) FROM mirror.projects WHERE project_id=101)`).Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
	if _, err := c.Publish(ctx, 101, "saved", []byte(body)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Publish(ctx, 101, "saved", []byte(strings.Replace(body, "sample", "changed", 1))); err == nil {
		t.Fatal("reused key with different metadata")
	}
	if _, err := c.Publish(ctx, 101, "gone", []byte(`{"repoId":"scratch-101","observedAt":"2026-01-02T00:00:00Z","result":"gone","collectionStatus":"inaccessible"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Publish(ctx, 101, "late", []byte(strings.Replace(body, "sample", "late", 1))); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := f.db.QueryRow("SELECT a.status FROM archive.projects a JOIN mirror.projects m USING(project_id) WHERE a.project_id=101 AND a.status=m.status AND a.title='sample' AND a.last_observed_at=m.last_observed_at").Scan(&status); err != nil || status != "gone" {
		t.Fatal(status, err)
	}
}

func TestWorkRequestValidation(t *testing.T) {
	f := newExecutionFixture(t)
	const root = api.WorksPath + "101"
	for _, tc := range []struct {
		method, path, token, body string
		status                    int
	}{
		{"GET", root, "", "", 401},
		{"GET", root, "reader", "", 404},
		{"GET", api.WorksPath + "01", "reader", "", 400},
		{"GET", root + "/versions", "reader", "", 200},
		{"GET", root + "/versions/bad", "reader", "", 400},
		{"GET", root + "/versions/" + strings.Repeat("a", 64), "reader", "", 404},
		{"GET", root + "/versions/" + strings.Repeat("a", 64) + "/assets/invalid", "reader", "", 400},
		{"POST", api.CurrentVersionsPath, "reader", "[]", 400},
		{"POST", api.CurrentVersionsPath, "reader", "[1,1]", 400},
		{"POST", api.CurrentVersionsPath, "reader", "[0]", 400},
		{"POST", root + "/files", "reader", "[]", 400},
		{"POST", root + "/files", "reader", `["invalid"]`, 400},
		{"POST", root + "/files", "reader", fmt.Sprintf("[%q]", executorAsset), 404},
		{"POST", root + "/assets", "reader", fmt.Sprintf("[%q]", executorAsset), 403},
		{"POST", root + "/assets", "publisher", "[]", 400},
		{"POST", root + "/assets", "publisher", `["invalid"]`, 400},
		{"POST", root + "/source", "publisher", `{"size":-1}`, 400},
		{"POST", root + "/repair", "publisher", `{"version":"bad"}`, 400},
		{"POST", root + "/publish", "publisher", `{}`, 400},
		{"POST", root + "/publish", "publisher", fmt.Sprintf(`{"operation":"op","version":%q,"size":5,"format":"scratch3_json","assets":[],"upload":"bad"}`, strings.Repeat("a", 64)), 400},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "application/json")
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		w := httptest.NewRecorder()
		f.handler.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Errorf("%s %s %s: got %d, want %d", tc.method, tc.path, tc.body, w.Code, tc.status)
		}
	}
}

func TestWorkRepairReplay(t *testing.T) {
	f := newExecutionFixture(t)
	ctx := t.Context()
	store := storage.Works{DB: f.db}
	if _, err := store.Ensure(ctx, 101); err != nil {
		t.Fatal(err)
	}
	v := strings.Repeat("a", 64)
	in := api.WorkCommit{Operation: "initial", SourceIntent: api.SourceIntent{Format: "scratch3_json", Version: v, Size: 42}, Assets: []string{executorAsset}}
	saved, err := store.Save(ctx, 101, in, map[string]string{executorAsset: "missing"})
	if err != nil {
		t.Fatal(err)
	}
	reader := api.WorkClient{RepositoryClient: f.reader.Repository}
	writer := reader
	writer.Token = "publisher"
	if ok, err := reader.HasAsset(ctx, 101, v, executorAsset); err != nil || ok {
		t.Fatal(ok, err)
	}
	f.available.Store(false)
	pending, err := writer.Repair(ctx, 101, v, executorAsset)
	if err != nil || pending.Revision != saved.Revision || pending.Missing[executorAsset] != "missing" {
		t.Fatal(pending, err)
	}
	f.available.Store(true)
	for range 2 {
		fixed, err := writer.Repair(ctx, 101, v, executorAsset)
		if err != nil || len(fixed.Missing) != 0 || fixed.Revision != saved.Revision+1 {
			t.Fatal(fixed, err)
		}
	}
	for _, ref := range []struct{ version, name string }{{strings.Repeat("b", 64), executorAsset}, {v, strings.Repeat("c", 32) + ".svg"}} {
		_, err := writer.Repair(ctx, 101, ref.version, ref.name)
		var status interface{ HTTPStatus() int }
		if !errors.As(err, &status) || status.HTTPStatus() != 409 {
			t.Fatal("expected stale reference conflict", err)
		}
	}
}

func (f *directFixture) MirrorEnabled() bool { return f.mirror }
func (f *directFixture) ImageURL(kind string, id int64) (string, error) {
	return "https://image.test/" + kind, nil
}
func TestMirrorPublication(t *testing.T) {
	testWorkDirectSource(t, "scratch3_json", scratchFixture(t, "project-a.json"), true, true)
}
