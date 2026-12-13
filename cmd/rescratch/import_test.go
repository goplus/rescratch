package main

import (
	"archive/zip"
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/goplus/rescratch/internal/web/http"
	"github.com/goplus/rescratch/internal/web/query"
)

// A Scratch importer uses the same publication and public read paths as Sync,
// even when this deployment has never had a collection run or a Sync server.
func TestImportWithoutSync(t *testing.T) {
	const id = 382035329
	const idText = "382035329"
	db := testpostgres.New(t, "../../migrations")
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(storage.NewSnapshots(db), backend)
	defer objects.Close()
	repo := storage.RepoID(id)
	private, err := archivehttp.NewHandlerWithPartners(storage.NewCatalog(db, objects), objects, "sync-token", "import-token", "", []string{repo}, storage.NewSnapshots(db), "admin", true, false)
	if err != nil {
		t.Fatal(err)
	}
	git := httptest.NewTLSServer(private)
	defer git.Close()
	previous := http.DefaultClient
	http.DefaultClient = git.Client()
	t.Cleanup(func() { http.DefaultClient = previous })
	t.Setenv("RESCRATCH_GIT_URL", git.URL)
	t.Setenv("RESCRATCH_IMPORT_TOKEN", "import-token")
	reader, err := query.New(db)
	if err != nil {
		t.Fatal(err)
	}
	public, err := web.NewHandler(web.Ports{ProjectReader: reader, Files: reader, Marker: reader, Exports: reader, Objects: objects}, false)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(public)
	defer server.Close()

	dir := t.TempDir()
	stage := func(path, content string) archiveapi.RepositoryFile {
		t.Helper()
		digest := fmt.Sprintf("%x", sha256.Sum256([]byte(content)))
		if err := os.WriteFile(filepath.Join(dir, digest), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		return archiveapi.RepositoryFile{Path: path, SHA256: digest, Size: int64(len(content))}
	}
	assetData := "<svg/>"
	asset := stage(fmt.Sprintf("%x.svg", md5.Sum([]byte(assetData))), assetData)
	sourceData := fmt.Sprintf(`{"targets":[{"costumes":[{"md5ext":%q}]}]}`, asset.Path)
	source := stage("project.json", sourceData)
	p := archiveapi.Publication{ObservedAt: time.Now().UTC(), Result: "ok", Status: "complete", RepoID: repo,
		Metadata: &archiveapi.Metadata{ID: id, Public: new(true), Title: new("作品导入")},
		Metrics:  &archiveapi.Metrics{Views: new(int64(12))},
		Source:   &archiveapi.Source{Format: "scratch3_json", RepositoryFile: source},
		Assets:   []archiveapi.Asset{{MD5Ext: asset.Path, Status: "ok", Object: &archiveapi.Object{SHA256: asset.SHA256, Size: asset.Size}}},
		Snapshot: &archiveapi.Snapshot{Kind: "replace", Files: []archiveapi.RepositoryFile{source, asset}},
	}
	body, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(dir, "publication.json")
	if err := os.WriteFile(manifest, body, 0600); err != nil {
		t.Fatal(err)
	}
	call := func(args ...string) []byte {
		t.Helper()
		var out bytes.Buffer
		if err := run(t.Context(), args, &out); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return out.Bytes()
	}
	args := []string{"import", idText, "--publication", manifest, "--publication-id", "from-disk", "--objects", dir}
	reject := func(args ...string) {
		t.Helper()
		var out bytes.Buffer
		if err := run(t.Context(), args, &out); err == nil || out.Len() != 0 {
			t.Fatalf("published invalid input: %v -> %q (%v)", args, out.Bytes(), err)
		}
	}
	// Reject a foreign repository, a fabricated run and bad object content before issuing a receipt.
	for _, change := range []func(*archiveapi.Publication){
		func(q *archiveapi.Publication) { q.RepoID = "wrong-repo" },
		func(q *archiveapi.Publication) {
			runID := uuid.New()
			q.Provenance = &archiveapi.Provenance{RunID: &runID}
		},
		func(q *archiveapi.Publication) { copy := *q.Source; copy.SHA256 = "../escape"; q.Source = &copy },
		func(q *archiveapi.Publication) { copy := *q.Source; copy.Size++; q.Source = &copy },
	} {
		bad := p
		change(&bad)
		content, err := json.Marshal(bad)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(manifest, content, 0600); err != nil {
			t.Fatal(err)
		}
		reject(args...)
	}
	if err := os.WriteFile(manifest, body, 0600); err != nil {
		t.Fatal(err)
	}
	assetPath := filepath.Join(dir, asset.SHA256)
	if err := os.WriteFile(assetPath, bytes.Repeat([]byte{'x'}, len(assetData)), 0600); err != nil {
		t.Fatal(err)
	}
	reject(args...)
	if err := os.Remove(assetPath); err != nil {
		t.Fatal(err)
	}
	reject(args...)
	var publications int
	if err := db.QueryRow("SELECT count(*) FROM mirror.catalog_publication_operations").Scan(&publications); err != nil || publications != 0 {
		t.Fatalf("published after failed upload: %d %v", publications, err)
	}
	if err := os.WriteFile(assetPath, []byte(assetData), 0600); err != nil {
		t.Fatal(err)
	}
	first, replay := call(args...), call(args...)
	if !bytes.Equal(first, replay) {
		t.Fatalf("different receipts: %s vs %s", first, replay)
	}
	var receipt archiveapi.Receipt
	if err := json.Unmarshal(first, &receipt); err != nil || receipt.HistoryID == nil || receipt.CommitID == nil {
		t.Fatalf("receipt %s: %v", first, err)
	}
	checkPartnerImport(t, private, idText, source.SHA256, sourceData)
	var history historyPage
	if err := json.Unmarshal(call("log", idText, "--api-url", server.URL, "--json"), &history); err != nil || len(history.Items) != 1 || history.Items[0].HistoryID != *receipt.HistoryID {
		t.Fatalf("history %+v: %v", history, err)
	}
	resp, err := http.Get(fmt.Sprintf("%s/api/v1/projects/%s/history/%d", server.URL, idText, *receipt.HistoryID))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var detail api.ProjectHistoryDetailResponse
	if err := json.NewDecoder(resp.Body).Decode(&detail); err != nil || resp.StatusCode != 200 || detail.RunID != nil || detail.Attributes == nil || detail.Attributes.Title == nil || *detail.Attributes.Title != "作品导入" || detail.Metrics == nil || detail.Metrics.Views == nil || *detail.Metrics.Views != 12 || detail.MissingAssets == nil || len(detail.MissingAssets) != 0 {
		t.Fatalf("history detail %+v: %v", detail, err)
	}
	if got := string(call("cat", idText, "--api-url", server.URL)); got != sourceData {
		t.Fatalf("source %q", got)
	}
	archive := filepath.Join(dir, "export.zip")
	call("export", idText, "--api-url", server.URL, "--output", archive)
	z, err := zip.OpenReader(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	files := map[string]string{}
	for _, entry := range z.File {
		if entry.Name != source.Path && entry.Name != asset.Path {
			continue
		}
		f, err := entry.Open()
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(f)
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
		files[entry.Name] = string(b)
	}
	if !reflect.DeepEqual(files, map[string]string{source.Path: sourceData, asset.Path: assetData}) {
		t.Fatalf("exported files: %v", files)
	}
	var runs int
	if err := db.QueryRow("SELECT count(*) FROM sync.collection_runs").Scan(&runs); err != nil || runs != 0 {
		t.Fatalf("runs %d: %v", runs, err)
	}
}
