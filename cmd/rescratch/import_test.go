package main

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"sync/atomic"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
)

// Exercise legacy import against its original HTTP contract.
func TestImportWithoutSync(t *testing.T) {
	const id = 382035329
	const idText = "382035329"
	repo := "scratch-project-382035329"
	handler, _ := legacyRepo(t)
	var publications atomic.Int32
	git := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer import-token" {
			t.Error("wrong credentials")
			w.WriteHeader(401)
			return
		}
		switch r.URL.Path {
		case "/internal/v1/catalog/projects/" + idText + "/sync-state":
			json.NewEncoder(w).Encode(archiveapi.State{ProjectID: id, RepoID: repo})
		case "/internal/v1/catalog/projects/" + idText + "/publications/from-disk":
			var q archiveapi.Publication
			if r.Method != "PUT" || json.NewDecoder(r.Body).Decode(&q) != nil || q.RepoID != repo || q.Source == nil || len(q.Assets) != 1 {
				t.Error("invalid publication")
				w.WriteHeader(400)
				return
			}
			publications.Add(1)
			json.NewEncoder(w).Encode(archiveapi.Receipt{ProjectID: id, PublicationID: "from-disk", HistoryID: new(int64(1)), CommitID: new("commit")})
		default:
			handler.ServeHTTP(w, r)
		}
	}))
	defer git.Close()
	previous := http.DefaultClient
	http.DefaultClient = git.Client()
	t.Cleanup(func() { http.DefaultClient = previous })
	t.Setenv("RESCRATCH_GIT_URL", git.URL)
	t.Setenv("RESCRATCH_IMPORT_TOKEN", "import-token")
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
	if publications.Load() != 0 {
		t.Fatal("published after failed upload")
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
}
