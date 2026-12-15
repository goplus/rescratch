package webarchive_test

import (
	"archive/zip"
	"bytes"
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

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/goplus/rescratch/internal/web/http"
	"github.com/goplus/rescratch/internal/web/query"
	"github.com/lib/pq"
)

func TestDirectImportWebUsesObservationCommitAfterRepair(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	db.SetMaxOpenConns(1)
	snapshots := storage.NewSnapshots(db)
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(snapshots, backend)
	t.Cleanup(func() { objects.Close() })
	const id int64 = 100
	repo := storage.RepoID(id)
	if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
		t.Fatal(err)
	}
	upload := func(path string, raw []byte, md5sum string) archive.File {
		t.Helper()
		f := archive.File{Path: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(raw)), Size: int64(len(raw))}
		if _, err := objects.Upload(ctx, repo, f.SHA256, md5sum, f.Size, bytes.NewReader(raw)); err != nil {
			t.Fatal(err)
		}
		return f
	}
	original, asset := []byte(`{"targets":[]}`), []byte("archived asset")
	src := upload("project.json", original, "")
	assetMD5 := fmt.Sprintf("%x", md5.Sum(asset))
	name := assetMD5 + ".svg"
	firstMetadata := []byte(`{"id":100,"public":true,"title":"first"}`)
	firstObject := upload("metadata", firstMetadata, "")
	p := archive.ProjectPublication{ObservedAt: time.Now().UTC().Truncate(time.Microsecond), RepoID: repo, Result: "ok", Status: "partial",
		Metadata: &archive.Metadata{ID: id, Title: new("first"), Public: new(true)}, Metrics: &archive.Metrics{Views: new(int64(2))},
		RawMetadata: &archive.Object{SHA256: firstObject.SHA256, Size: firstObject.Size},
		Source:      &archive.Source{Format: "scratch3_json", File: src}, Assets: []archive.PublishedAsset{{MD5Ext: name, Status: "missing"}},
		Snapshot: &archive.PublicationSnapshot{Kind: "replace", Files: []archive.File{src}}}
	c := storage.NewCatalog(db, objects)
	first, _, err := c.Publish(ctx, "import", "first", id, p)
	if err != nil || first.HistoryID == nil {
		t.Fatalf("import receipt: %+v %v", first, err)
	}
	file := upload(name, asset, assetMD5)
	p.ObservedAt = p.ObservedAt.Add(time.Hour)
	p.Status = "complete"
	p.Metadata.Title = new("after repair")
	p.Metrics.Views = new(int64(3))
	metadata := upload("metadata", []byte(`{"id":100,"public":true,"title":"after repair"}`), "")
	p.RawMetadata = &archive.Object{SHA256: metadata.SHA256, Size: metadata.Size}
	p.Assets[0] = archive.PublishedAsset{MD5Ext: name, Status: "ok", Object: &archive.Object{SHA256: file.SHA256, Size: file.Size}}
	p.Snapshot.ExpectedHead = first.CommitID
	p.Snapshot.Files = append(p.Snapshot.Files, file)
	if _, _, err := c.Publish(ctx, "import", "repair", id, p); err != nil {
		t.Fatal(err)
	}
	role := "web_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := db.Exec("CREATE ROLE " + role + "; GRANT USAGE ON SCHEMA mirror TO " + role + "; GRANT SELECT ON ALL TABLES IN SCHEMA mirror TO " + role + "; SET ROLE " + role); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("SELECT 1 FROM sync.collection_runs WHERE false"); err == nil {
		t.Fatal("web role unexpectedly accessed sync.collection_runs")
	} else {
		var denied *pq.Error
		if !errors.As(err, &denied) || denied.Code != "42501" {
			t.Fatalf("sync.collection_runs access: %v", err)
		}
	}
	t.Cleanup(func() {
		if _, err := db.Exec("RESET ROLE; DROP OWNED BY " + role + "; DROP ROLE " + role); err != nil {
			t.Error(err)
		}
	})
	reader, err := query.New(db)
	if err != nil {
		t.Fatal(err)
	}
	h, err := web.NewHandler(web.Ports{ProjectReader: reader, Files: reader, Marker: reader, Exports: reader, Objects: privateClient(t, objects, repo)}, false)
	if err != nil {
		t.Fatal(err)
	}
	root := "/api/v1/projects/100"
	at := fmt.Sprintf("?historyId=%d", *first.HistoryID)
	ver := root + "/versions/" + src.SHA256
	for _, url := range []string{"/health/ready", root, root + "/versions", ver, ver + at} {
		if w := request(t, h, "GET", url); w.Code != 200 {
			t.Fatalf("%s: %d %s", url, w.Code, w.Body)
		}
	}
	history := request(t, h, "GET", fmt.Sprintf("%s/history/%d", root, *first.HistoryID))
	var facts api.ProjectHistoryDetailResponse
	if history.Code != 200 || json.Unmarshal(history.Body.Bytes(), &facts) != nil || facts.RunID != nil || facts.Attributes == nil || facts.Attributes.Title == nil || *facts.Attributes.Title != "first" || facts.Metrics == nil || facts.Metrics.Views == nil || *facts.Metrics.Views != 2 || facts.Event.ObservedComplete == nil || *facts.Event.ObservedComplete || len(facts.MissingAssets) != 1 {
		t.Fatalf("immutable import facts: %s", history.Body)
	}
	getFile := func(url string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", url, nil))
		return w
	}
	for _, check := range []struct {
		url  string
		want []byte
	}{{ver + "/raw" + at, original}, {ver + "/assets/" + name, asset}} {
		w := getFile(check.url)
		if w.Code != 200 || !bytes.Equal(w.Body.Bytes(), check.want) {
			t.Fatalf("%s: %d %s", check.url, w.Code, w.Body)
		}
	}
	assertError(t, request(t, h, "GET", ver+"/assets/"+name+at), 404, "ASSET_NOT_FOUND")
	assertError(t, request(t, h, "GET", ver+"/export"+at), 409, "VERSION_INCOMPLETE")
	before := getFile(ver + "/export" + at + "&allowIncomplete=true")
	after := getFile(ver + "/export")
	if before.Code != 200 || after.Code != 200 {
		t.Fatalf("zip: %d %s / %d %s", before.Code, before.Body, after.Code, after.Body)
	}
	beforeFiles, afterFiles := readZIP(t, before.Body.Bytes()), readZIP(t, after.Body.Bytes())
	if _, ok := beforeFiles[name]; ok || !bytes.Equal(beforeFiles["project.json"], original) || !bytes.Equal(afterFiles["project.json"], original) || !bytes.Equal(afterFiles[name], asset) {
		t.Fatal("archive mixed files from different commits")
	}
	for _, files := range []map[string][]byte{beforeFiles, afterFiles} {
		if !bytes.Equal(files["source/project.json"], firstMetadata) {
			t.Fatalf("wrong first-observation metadata: %s", files["source/project.json"])
		}
	}

	t.Run("legacy observation with a fixed commit", func(t *testing.T) {
		run := uuid.New()
		if _, err := db.Exec("RESET ROLE"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`UPDATE mirror.observations SET publisher_id=NULL, publication_id=NULL,
			run_id=$2, missing_assets=NULL, files_complete=NULL, collection_status=NULL WHERE observation_id=$1`, first.ObservationID, run); err != nil {
			t.Fatal(err)
		}
		checkMissing := func(reason string) {
			t.Helper()
			view := getFile(ver + at)
			var detail api.ProjectVersionDetailResponse
			if view.Code != 200 || json.Unmarshal(view.Body.Bytes(), &detail) != nil || detail.Version.Complete ||
				len(detail.MissingAssets) != 1 || detail.MissingAssets[0].MD5Ext != name || detail.MissingAssets[0].Reason != reason {
				t.Fatalf("legacy version detail: %d %s", view.Code, view.Body)
			}
			assertError(t, request(t, h, "GET", ver+"/export"+at), 409, "VERSION_INCOMPLETE")
		}
		checkMissing("missing")

		if _, err := db.Exec(`INSERT INTO sync.collection_runs(run_id,config_path,configured_project_count,status,started_at,requested_rps,worker_count)
			VALUES($1,'legacy',1,'succeeded',now(),1,1)`, run); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO sync.collection_run_results
			(run_id,project_id,status,observation_id,version_id,missing_asset_count,missing_assets,finished_at)
			VALUES($1,$2,'partial',$3,$4,1,jsonb_build_array(jsonb_build_object('md5ext',$5::text,'reason','bad_hash')),now())`,
			run, id, first.ObservationID, src.SHA256, name); err != nil {
			t.Fatal(err)
		}
		migration, err := os.ReadFile("../../../migrations/009_legacy_observation_files.sql")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(string(migration)); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec("SET ROLE " + role); err != nil {
			t.Fatal(err)
		}
		checkMissing("bad_hash")
	})
}

func request(t *testing.T, handler http.Handler, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(method, path, nil))
	if w.Header().Get("X-Request-ID") == "" || w.Header().Get("Content-Type") != "application/json; charset=utf-8" {
		t.Fatal("missing response metadata")
	}
	return w
}

func assertError(t *testing.T, response *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	var result api.APIErrorResponse
	if response.Code != status || json.Unmarshal(response.Body.Bytes(), &result) != nil || result.Code != code || result.RequestID != response.Header().Get("X-Request-ID") {
		t.Fatalf("expected %d %s, got %d %s", status, code, response.Code, response.Body.String())
	}
}

func readZIP(t *testing.T, data []byte) map[string][]byte {
	t.Helper()
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	result := map[string][]byte{}
	for _, f := range z.File {
		body, e := f.Open()
		if e != nil {
			t.Fatal(e)
		}
		payload, e := io.ReadAll(body)
		_ = body.Close()
		if e != nil {
			t.Fatal(e)
		}
		result[f.Name] = payload
	}
	return result
}
