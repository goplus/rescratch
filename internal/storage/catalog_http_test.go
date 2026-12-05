package storage

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/catalog"
	"github.com/goplus/rescratch/model"
)

func TestCatalogPublicationHTTP(t *testing.T) {
	db := newSnapshotTestDB(t)
	db.SetMaxOpenConns(1)
	role := "archive_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := db.Exec("CREATE ROLE " + role + "; GRANT USAGE ON SCHEMA mirror TO " + role + "; GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA mirror TO " + role + "; GRANT USAGE ON ALL SEQUENCES IN SCHEMA mirror TO " + role + "; REVOKE ALL ON mirror.collection_run_results,mirror.collection_runs,mirror.request_attempts,mirror.crawl_state,mirror.pending_source_retries,mirror.sync_commit_plans FROM " + role + "; SET ROLE " + role); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := db.Exec("RESET ROLE; DROP OWNED BY " + role + "; DROP ROLE " + role); err != nil {
			t.Error(err)
		}
	})
	objects, err := OpenLocalObjects(NewSnapshots(db), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	raw, err := os.ReadFile("../../testdata/project-ids.txt")
	if err != nil {
		t.Fatal(err)
	}
	ids := strings.Fields(string(raw))
	repos := make([]string, len(ids))
	for i, id := range ids {
		repos[i] = "scratch-" + id
	}
	handler, err := NewPublisherHandler(objects, "sync-token", "import-token", repos)
	if err != nil {
		t.Fatal(err)
	}
	send := func(method, path, token string, data []byte, content string, want int) []byte {
		t.Helper()
		req := httptest.NewRequest(method, path, bytes.NewReader(data))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", content)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("%s %s: %d, want %d: %s", method, path, w.Code, want, w.Body)
		}
		return w.Body.Bytes()
	}
	for _, id := range ids {
		var state catalog.State
		if err := json.Unmarshal(send("GET", CatalogPrefix+id+"/sync-state", "sync-token", nil, "", 200), &state); err != nil || state.Exists || state.RepoID != "scratch-"+id {
			t.Fatalf("unexpected initial state: %+v, %v", state, err)
		}
	}
	id, _ := strconv.ParseInt(ids[0], 10, 64)
	repo := repos[0]
	base := CatalogPrefix + ids[0]
	url := base + "/publications/first"
	source := []byte(`{"targets":[]}`)
	file := model.RepositoryFile{Path: "project.json", SHA256: fmt.Sprintf("%x", sha256.Sum256(source)), Size: int64(len(source))}
	meta := catalog.Metadata{ID: id, Public: new(true), Title: new("initial")}
	p := catalog.Publication{ObservedAt: time.Now().UTC().Truncate(time.Microsecond), Result: "ok", Status: "complete", RepoID: repo, Metadata: &meta, Metrics: &catalog.Metrics{Views: new(int64(12))}, Source: &catalog.Source{RepositoryFile: file, Format: "scratch3_json"}, Snapshot: &catalog.Snapshot{Kind: "replace", Files: []model.RepositoryFile{file}}}
	body, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	send("PUT", InternalPrefix+repo, "import-token", nil, "", 201)
	denied := send("PUT", InternalPrefix+repo+"/operations/direct", "import-token", []byte(`{"mode":"main","expectedHead":null,"files":[]}`), "application/json", 403)
	if !bytes.Contains(denied, []byte("PERMISSION_DENIED")) {
		t.Fatalf("import commit: %s", denied)
	}
	send("PUT", url, "sync-token", body, "application/json", 409)
	send("GET", url, "sync-token", nil, "", 404)
	send("PUT", InternalPrefix+repo+"/objects/"+file.SHA256, "import-token", source, "application/octet-stream", 201)
	// Fail after the commit and observation have been written, before publishing the receipt.
	if _, err = db.Exec("RESET ROLE; ALTER TABLE mirror.catalog_publication_operations ADD CHECK (publication_id <> 'first'); SET ROLE " + role); err != nil {
		t.Fatal(err)
	}
	send("PUT", url, "sync-token", body, "application/json", 503)
	var count int
	if err = db.QueryRow("SELECT (SELECT count(*) FROM mirror.projects)+(SELECT count(*) FROM mirror.repository_commits)+(SELECT count(*) FROM mirror.observations)+(SELECT count(*) FROM mirror.repositories WHERE main_commit_id IS NOT NULL)").Scan(&count); err != nil || count != 0 {
		t.Fatalf("partial publication: %d %v", count, err)
	}
	if _, err = db.Exec("RESET ROLE; ALTER TABLE mirror.catalog_publication_operations DROP CONSTRAINT catalog_publication_operations_publication_id_check; SET ROLE " + role); err != nil {
		t.Fatal(err)
	}
	first := send("PUT", url, "sync-token", body, "application/json", 201)
	for _, replay := range [][]byte{send("PUT", url, "sync-token", body, "application/json", 200), send("GET", url, "sync-token", nil, "", 200)} {
		if !bytes.Equal(first, replay) {
			t.Fatalf("receipt changed: %s / %s", first, replay)
		}
	}
	send("GET", url, "import-token", nil, "", 404)
	var state catalog.State
	if err = json.Unmarshal(send("GET", base+"/sync-state", "sync-token", nil, "", 200), &state); err != nil || !state.Exists || state.Current == nil || state.Head == nil || state.Current.CommitID != *state.Head || state.Current.Source.RepositoryFile != file {
		t.Fatalf("published state: %+v %v", state, err)
	}
	p.ObservedAt = p.ObservedAt.Add(time.Second)
	p.Snapshot = &catalog.Snapshot{Kind: "reuse", CommitID: *state.Head}
	body, err = json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	send("PUT", url, "sync-token", body, "application/json", 409)
	send("PUT", url, "import-token", body, "application/json", 201)
	var commits, obs, receipts int
	if err = db.QueryRow("SELECT (SELECT count(*) FROM mirror.repository_commits),(SELECT count(*) FROM mirror.observations),(SELECT count(*) FROM mirror.catalog_publication_operations)").Scan(&commits, &obs, &receipts); err != nil || commits != 1 || obs != 2 || receipts != 2 {
		t.Fatalf("commits=%d observations=%d receipts=%d: %v", commits, obs, receipts, err)
	}

	// A new source, followed by a return to the first one, is two switches.
	original := p.Source
	next := []byte(`{"targets":[{}]}`)
	nextFile := model.RepositoryFile{Path: "project.json", SHA256: fmt.Sprintf("%x", sha256.Sum256(next)), Size: int64(len(next))}
	send("PUT", InternalPrefix+repo+"/objects/"+nextFile.SHA256, "sync-token", next, "application/octet-stream", 201)
	publish := func(key string, want int) catalog.Receipt {
		t.Helper()
		data, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		response := send("PUT", base+"/publications/"+key, "sync-token", data, "application/json", want)
		var receipt catalog.Receipt
		if want == 201 {
			if err = json.Unmarshal(response, &receipt); err != nil {
				t.Fatal(err)
			}
		}
		return receipt
	}
	p.Source = &catalog.Source{RepositoryFile: nextFile, Format: original.Format}
	p.ObservedAt = p.ObservedAt.Add(time.Second)
	p.Snapshot = &catalog.Snapshot{Kind: "replace", ExpectedHead: state.Head, Files: []model.RepositoryFile{nextFile}}
	second := publish("second", 201)
	p.ObservedAt = p.ObservedAt.Add(time.Second)
	p.Source = original
	p.Snapshot = &catalog.Snapshot{Kind: "replace", ExpectedHead: state.Head, Files: []model.RepositoryFile{file}}
	publish("stale-head", 409)
	p.Snapshot.ExpectedHead = second.CommitID
	reverted := publish("revert", 201)
	var reason string
	if err = db.QueryRow("SELECT reason FROM mirror.version_history WHERE history_id=$1", reverted.HistoryID).Scan(&reason); err != nil || reason != "content_reverted" {
		t.Fatalf("revert: %q %v", reason, err)
	}
	if !bytes.Equal(first, send("GET", url, "sync-token", nil, "", 200)) {
		t.Fatal("original receipt changed after head moved")
	}
	p.ObservedAt = p.ObservedAt.Add(-4 * time.Second)
	p.Source = &catalog.Source{RepositoryFile: nextFile, Format: original.Format}
	p.Snapshot = &catalog.Snapshot{Kind: "reuse", CommitID: *second.CommitID}
	publish("late", 201)
	if err = json.Unmarshal(send("GET", base+"/sync-state", "sync-token", nil, "", 200), &state); err != nil || state.Head == nil || *state.Head != *reverted.CommitID || state.Current == nil || state.Current.VersionID != file.SHA256 {
		t.Fatalf("late publication moved current version: %+v %v", state, err)
	}

	// The missing asset is attached later; the earlier receipt must still describe the partial tree.
	assetBytes := []byte("asset")
	md := fmt.Sprintf("%x", md5.Sum(assetBytes))
	sha := fmt.Sprintf("%x", sha256.Sum256(assetBytes))
	assetFile := model.RepositoryFile{Path: md + ".svg", SHA256: sha, Size: int64(len(assetBytes))}
	p.ObservedAt = p.ObservedAt.Add(6 * time.Second)
	p.Source = original
	p.Status = "partial"
	p.Assets = []catalog.Asset{{MD5Ext: assetFile.Path, Status: "missing"}}
	p.Snapshot = &catalog.Snapshot{Kind: "reuse", CommitID: *state.Head}
	partial := publish("partial", 201)
	if partial.FilesComplete == nil || *partial.FilesComplete || len(partial.MissingAssets) != 1 {
		t.Fatalf("partial receipt: %+v", partial)
	}
	// A missing reference still belongs to this source version on later publications.
	p.Status = "complete"
	p.Assets = nil
	publish("repair", 400)
	send("GET", base+"/publications/repair", "sync-token", nil, "", 404)
	if err = json.Unmarshal(send("GET", base+"/sync-state", "sync-token", nil, "", 200), &state); err != nil || state.Current == nil || state.Current.Complete || len(state.Current.Assets) != 1 || state.Current.Assets[0].MD5Ext != assetFile.Path || state.Current.Assets[0].Status != "missing" {
		t.Fatalf("omitted asset changed published state: %+v, %v", state.Current, err)
	}
	if _, err = objects.Upload(t.Context(), repo, sha, md, assetFile.Size, bytes.NewReader(assetBytes)); err != nil {
		t.Fatal(err)
	}
	p.Status = "complete"
	p.ObservedAt = p.ObservedAt.Add(time.Second)
	p.Assets = []catalog.Asset{{MD5Ext: assetFile.Path, Status: "ok", Object: &catalog.Object{SHA256: sha, Size: assetFile.Size}}}
	p.Snapshot = &catalog.Snapshot{Kind: "replace", ExpectedHead: state.Head, Files: []model.RepositoryFile{file, assetFile}}
	repaired := publish("repair", 201)
	if repaired.FilesComplete == nil || !*repaired.FilesComplete || *repaired.VersionID != *partial.VersionID || *repaired.CommitID == *partial.CommitID || repaired.HistoryID != nil {
		t.Fatalf("repair receipt: %+v", repaired)
	}
	if err = json.Unmarshal(send("GET", base+"/publications/partial", "sync-token", nil, "", 200), &partial); err != nil || *partial.FilesComplete || len(partial.MissingAssets) != 1 {
		t.Fatalf("partial receipt after repair: %+v, %v", partial, err)
	}
}
