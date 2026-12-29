package archivehttp

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/lib/pq"
)

func TestRepoIDWithoutStorage(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	h, err := NewHandler(storage.NewCatalog(db, nil), nil, "sync", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", CatalogPrefix+"1/sync-state?view=repo", nil)
	req.Header.Set("Authorization", "Bearer sync")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatal(w.Body.String())
	}
	var fields map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &fields); err != nil || len(fields) != 2 || fields["projectId"] != float64(1) || fields["repoId"] != "scratch-1" {
		t.Fatalf("unexpected repo response: %s", w.Body)
	}
}

func TestProjectStateConnectionTimeout(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	h, err := NewHandler(storage.NewCatalog(db, nil), nil, "sync", "", nil)
	if err != nil {
		t.Fatal(err)
	}

	// 占住唯一连接，使状态查询在等待连接时达到请求期限。
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, "GET", CatalogPrefix+"1/sync-state", nil)
	req.Header.Set("Authorization", "Bearer sync")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 503 {
		t.Fatalf("status %d, body %s", w.Code, w.Body)
	}
	assertJSONFields(t, w.Body.Bytes(), map[string]string{"code": `"STORAGE_UNAVAILABLE"`})
}

func TestPrivateRouteAccessBeforeDatabase(t *testing.T) {
	repos := []string{"scratch-1"}
	for _, tokens := range [][2]string{{"same", "same"}, {"sync", "invalid token"}, {"", "import"}} {
		if _, err := NewHandler(nil, nil, tokens[0], tokens[1], repos); err == nil {
			t.Errorf("accepted invalid credentials %q", tokens)
		}
	}
	h, err := NewHandler(nil, nil, "sync", "import", repos)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path, token, code string
		want                      int
	}{
		{"GET", CatalogPrefix + "invalid/sync-state", "", "UNAUTHENTICATED", 401},
		{"GET", CatalogPrefix + "01/sync-state", "sync", "INVALID_ARGUMENT", 400},
		{"GET", CatalogPrefix + "2/sync-state?view=repo", "import", "PERMISSION_DENIED", 403},
		{"GET", CatalogPrefix + "2/sync-state", "import", "PERMISSION_DENIED", 403},
		{"GET", CatalogPrefix + "1/publications/bad.id", "import", "INVALID_ARGUMENT", 400},
		{"PUT", CatalogPrefix + "1/publications/first", "sync", "INVALID_ARGUMENT", 400},
		{"PUT", InternalPrefix + "scratch-1/operations/direct", "import", "PERMISSION_DENIED", 403},
		{"PUT", InternalPrefix + "scratch-1/operations/direct", "sync", "INVALID_ARGUMENT", 400},
	} {
		t.Run(tc.path+"/"+tc.token, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			req.Header.Set("Authorization", "Bearer "+tc.token)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			var response struct {
				Code      string
				RequestID string
			}
			if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.want || response.Code != tc.code || response.RequestID == "" || response.RequestID != w.Header().Get("X-Request-ID") {
				t.Fatalf("status=%d body=%s", w.Code, w.Body)
			}
		})
	}
}

func TestTokenValidationUsesCurrentConfigurationKeys(t *testing.T) {
	tests := []struct {
		name, want string
		call       func() error
	}{
		{"publisher", "auth.publisher_token_env", func() error {
			_, err := NewHandler(nil, nil, "", "import", nil)
			return err
		}},
		{"importer", "auth.importer_token_env", func() error {
			_, err := NewHandler(nil, nil, "publisher", "bad token", nil)
			return err
		}},
		{"reader", "auth.reader_token_env", func() error {
			_, err := NewHandlerWithReader(nil, nil, "publisher", "importer", "bad token", nil)
			return err
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.call(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestReaderToken(t *testing.T) {
	for _, token := range []string{"sync", "import", "bad token"} {
		if _, err := NewHandlerWithReader(nil, nil, "sync", "import", token, nil); err == nil {
			t.Fatalf("accepted reader token %q", token)
		}
	}
	h, err := NewHandlerWithReader(nil, nil, "sync", "import", "reader", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"PUT", CatalogPrefix + "123/publications/first", 403},
		{"PUT", InternalPrefix + "scratch-123/objects/first", 403},
		{"GET", CatalogPrefix + "123/publications/bad.id", 400},
	} {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("Authorization", "Bearer reader")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("%s %s: %d %s", tc.method, tc.path, w.Code, w.Body)
		}
		if tc.status == 403 {
			assertJSONFields(t, w.Body.Bytes(), map[string]string{"code": `"PERMISSION_DENIED"`})
		}
	}
}

func TestArchiveScopeOnlyGrantsCollectionOperations(t *testing.T) {
	h, err := NewHandler(nil, nil, "sync", "import", []string{"scratch-1", "demo"})
	if err != nil {
		t.Fatal(err)
	}
	// An invalid request body yields 400 only after the route grants access.
	for _, tc := range []struct {
		method, path, token string
		want                int
	}{
		{"PUT", CatalogPrefix + "2/publications/first", "sync", 400},
		{"PUT", CatalogPrefix + "2/publications/first", "import", 403},
		{"POST", InternalPrefix + "scratch-2/objects/check", "sync", 400},
		{"POST", InternalPrefix + "scratch-2/objects/check", "import", 403},
		{"PUT", InternalPrefix + "scratch-2/operations/direct", "sync", 403},
		{"GET", InternalPrefix + "scratch-2/refs/heads/main", "sync", 403},
		{"PUT", InternalPrefix + "scratch-1/operations/direct", "sync", 400},
		{"PUT", InternalPrefix + "demo/operations/direct", "sync", 400},
		{"PUT", InternalPrefix + "demo/operations/direct", "import", 403},
		{"POST", InternalPrefix + "other/objects/check", "sync", 403},
		{"POST", InternalPrefix + "scratch-02/objects/check", "sync", 403},
		{"POST", InternalPrefix + "scratch-0/objects/check", "sync", 403},
		{"POST", InternalPrefix + "scratch-draft/objects/check", "sync", 403},
		{"POST", InternalPrefix + "scratch-9223372036854775807/objects/check", "sync", 400},
		{"POST", InternalPrefix + "scratch-9223372036854775808/objects/check", "sync", 403},
	} {
		t.Run(tc.path+"/"+tc.token, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			req.Header.Set("Authorization", "Bearer "+tc.token)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != tc.want {
				t.Fatalf("expected %d, got %d: %s", tc.want, w.Code, w.Body.String())
			}
		})
	}
}

func TestCatalogReplaysReceiptsFrom2491f18(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	h, err := NewHandler(storage.NewCatalog(db, nil), nil, "sync-token", "", []string{"scratch-7"})
	if err != nil {
		t.Fatal(err)
	}
	// Seed the digests from the old Git Server. Generating them with the
	// current server would also pass if both sides of the test drifted together.
	for _, tc := range []struct{ name, digest string }{
		{"first-publication", "e6a99e98097b4a65eee41b56a1ea3a0d1931a648464287ab011d498e7ec08c8b"},
		{"reuse-publication", "a220196c37a96e21f14f1c0bc3e73440fa5f5de374de6acd27cf3d552e80e6fd"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := db.ExecContext(t.Context(), `INSERT INTO mirror.catalog_publication_operations
				(publisher_id,publication_id,project_id,request_sha256,receipt_json)
				VALUES ('sync',$1,7,$2,jsonb_build_object('publicationId',$1::text,'projectId',7,
					'repoId','scratch-7','collectionStatus','complete','commitId','c7','historyId',42))`, tc.name, tc.digest)
			if err != nil {
				t.Fatal(err)
			}
			body, err := os.ReadFile("../../../api/archive/testdata/" + tc.name + ".json")
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest("PUT", CatalogPrefix+"7/publications/"+tc.name, bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer sync-token")
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			if w.Code != 200 {
				t.Fatalf("replay returned %d: %s", w.Code, w.Body)
			}
			assertJSONFields(t, w.Body.Bytes(), map[string]string{
				"publicationId": strconv.Quote(tc.name), "commitId": `"c7"`, "historyId": "42",
			})
		})
	}
}

func TestCatalogPublicationHTTP(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	db.SetMaxOpenConns(1)
	role := "archive_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := db.Exec("CREATE ROLE " + role + "; GRANT USAGE ON SCHEMA mirror TO " + role + "; GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA mirror TO " + role + "; GRANT USAGE ON ALL SEQUENCES IN SCHEMA mirror TO " + role + "; SET ROLE " + role); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("SELECT 1 FROM sync.collection_runs WHERE false"); err == nil {
		t.Fatal("archive role unexpectedly accessed sync.collection_runs")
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
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(storage.NewSnapshots(db), backend)
	defer objects.Close()
	raw, err := os.ReadFile("../../../testdata/project-ids.txt")
	if err != nil {
		t.Fatal(err)
	}
	ids := strings.Fields(string(raw))
	repos := make([]string, len(ids))
	for i, id := range ids {
		repos[i] = "scratch-" + id
	}
	handler, err := NewHandler(storage.NewCatalog(db, objects), objects, "sync-token", "import-token", repos)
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
		raw := send("GET", CatalogPrefix+id+"/sync-state", "sync-token", nil, "", 200)
		// Check wire names and explicit nulls independently of the Go response types.
		assertJSONFields(t, raw, map[string]string{
			"projectId": id, "repoId": strconv.Quote("scratch-" + id), "exists": "false",
			"headCommitId": "null", "currentVersion": "null",
		})
	}
	id, _ := strconv.ParseInt(ids[0], 10, 64)
	repo := repos[0]
	base := CatalogPrefix + ids[0]
	url := base + "/publications/first"
	source := []byte(`{"targets":[]}`)
	file := archiveapi.RepositoryFile{Path: "project.json", SHA256: fmt.Sprintf("%x", sha256.Sum256(source)), Size: int64(len(source))}
	meta := archiveapi.Metadata{ID: id, Public: new(true), Title: new("initial")}
	p := archiveapi.Publication{ObservedAt: time.Now().UTC().Truncate(time.Microsecond), Result: "ok", Status: "complete", RepoID: repo, Metadata: &meta, Metrics: &archiveapi.Metrics{Views: new(int64(12))}, Source: &archiveapi.Source{RepositoryFile: file, Format: "scratch3_json"}, Snapshot: &archiveapi.Snapshot{Kind: "replace", Files: []archiveapi.RepositoryFile{file}}}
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
	send("PUT", url, "sync-token", body, "application/json", 500)
	var count int
	if err = db.QueryRow("SELECT (SELECT count(*) FROM mirror.projects)+(SELECT count(*) FROM mirror.repository_commits)+(SELECT count(*) FROM mirror.observations)+(SELECT count(*) FROM mirror.repositories WHERE main_commit_id IS NOT NULL)").Scan(&count); err != nil || count != 0 {
		t.Fatalf("partial publication: %d %v", count, err)
	}
	if _, err = db.Exec("RESET ROLE; ALTER TABLE mirror.catalog_publication_operations DROP CONSTRAINT catalog_publication_operations_publication_id_check; SET ROLE " + role); err != nil {
		t.Fatal(err)
	}
	send("HEAD", url, "sync-token", nil, "", 404)
	first := send("PUT", url, "sync-token", body, "application/json", 201)
	assertJSONFields(t, first, map[string]string{
		"publicationId": `"first"`, "collectionStatus": `"complete"`, "filesComplete": "true", "missingAssets": "[]",
	})
	send("HEAD", url, "sync-token", nil, "", 200)
	for _, replay := range [][]byte{send("PUT", url, "sync-token", body, "application/json", 200), send("GET", url, "sync-token", nil, "", 200)} {
		if !bytes.Equal(first, replay) {
			t.Fatalf("receipt changed: %s / %s", first, replay)
		}
	}
	send("GET", url, "import-token", nil, "", 404)
	var state archiveapi.State
	if err = json.Unmarshal(send("GET", base+"/sync-state", "sync-token", nil, "", 200), &state); err != nil || !state.Exists || state.Current == nil || state.Head == nil || state.Current.CommitID != *state.Head || state.Current.Source.RepositoryFile != file {
		t.Fatalf("published state: %+v %v", state, err)
	}
	versionIDs, _ := json.Marshal([]int64{state.ProjectID, state.ProjectID + 1})
	var versions []archiveapi.State
	if err = json.Unmarshal(send("POST", archiveapi.CurrentVersionsPath, "sync-token", versionIDs, "application/json", 200), &versions); err != nil || len(versions) != 2 || versions[0].Current == nil || versions[0].Current.Source.SHA256 != file.SHA256 || versions[1].Current != nil {
		t.Fatal(versions, err)
	}
	p.ObservedAt = p.ObservedAt.Add(time.Second)
	p.Snapshot = &archiveapi.Snapshot{Kind: "reuse", CommitID: *state.Head}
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
	nextFile := archiveapi.RepositoryFile{Path: "project.json", SHA256: fmt.Sprintf("%x", sha256.Sum256(next)), Size: int64(len(next))}
	send("PUT", InternalPrefix+repo+"/objects/"+nextFile.SHA256, "sync-token", next, "application/octet-stream", 201)
	publish := func(key string, want int) archiveapi.Receipt {
		t.Helper()
		data, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		response := send("PUT", base+"/publications/"+key, "sync-token", data, "application/json", want)
		var receipt archiveapi.Receipt
		if want == 201 {
			if err = json.Unmarshal(response, &receipt); err != nil {
				t.Fatal(err)
			}
		}
		return receipt
	}
	p.Source = &archiveapi.Source{RepositoryFile: nextFile, Format: original.Format}
	p.ObservedAt = p.ObservedAt.Add(time.Second)
	p.Snapshot = &archiveapi.Snapshot{Kind: "replace", ExpectedHead: state.Head, Files: []archiveapi.RepositoryFile{nextFile}}
	second := publish("second", 201)
	p.ObservedAt = p.ObservedAt.Add(time.Second)
	p.Source = original
	p.Snapshot = &archiveapi.Snapshot{Kind: "replace", ExpectedHead: state.Head, Files: []archiveapi.RepositoryFile{file}}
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
	p.Source = &archiveapi.Source{RepositoryFile: nextFile, Format: original.Format}
	p.Snapshot = &archiveapi.Snapshot{Kind: "reuse", CommitID: *second.CommitID}
	publish("late", 201)
	if err = json.Unmarshal(send("GET", base+"/sync-state", "sync-token", nil, "", 200), &state); err != nil || state.Head == nil || *state.Head != *reverted.CommitID || state.Current == nil || state.Current.VersionID != file.SHA256 {
		t.Fatalf("late publication moved current version: %+v %v", state, err)
	}

	// The missing asset is attached later; the earlier receipt must still describe the partial tree.
	assetBytes := []byte("asset")
	md := fmt.Sprintf("%x", md5.Sum(assetBytes))
	sha := fmt.Sprintf("%x", sha256.Sum256(assetBytes))
	assetFile := archiveapi.RepositoryFile{Path: md + ".svg", SHA256: sha, Size: int64(len(assetBytes))}
	p.ObservedAt = p.ObservedAt.Add(6 * time.Second)
	p.Source = original
	p.Status = "partial"
	p.Assets = []archiveapi.Asset{{MD5Ext: assetFile.Path, Status: "missing"}}
	p.Snapshot = &archiveapi.Snapshot{Kind: "reuse", CommitID: *state.Head}
	partial := publish("partial", 201)
	assertJSONFields(t, send("GET", base+"/publications/partial", "sync-token", nil, "", 200), map[string]string{
		"publicationId": `"partial"`, "collectionStatus": `"partial"`, "filesComplete": "false",
	})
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
	p.Assets = []archiveapi.Asset{{MD5Ext: assetFile.Path, Status: "ok", Object: &archiveapi.Object{SHA256: sha, Size: assetFile.Size}}}
	p.Snapshot = &archiveapi.Snapshot{Kind: "replace", ExpectedHead: state.Head, Files: []archiveapi.RepositoryFile{file, assetFile}}
	repaired := publish("repair", 201)
	if repaired.FilesComplete == nil || !*repaired.FilesComplete || *repaired.VersionID != *partial.VersionID || *repaired.CommitID == *partial.CommitID || repaired.HistoryID != nil {
		t.Fatalf("repair receipt: %+v", repaired)
	}
	if err = json.Unmarshal(send("GET", base+"/publications/partial", "sync-token", nil, "", 200), &partial); err != nil || *partial.FilesComplete || len(partial.MissingAssets) != 1 {
		t.Fatalf("partial receipt after repair: %+v, %v", partial, err)
	}
}

func assertJSONFields(t *testing.T, raw []byte, want map[string]string) {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	for key, value := range want {
		if string(fields[key]) != value {
			t.Errorf("field %s = %s, want %s", key, fields[key], value)
		}
	}
}

func TestNumberedRepositoryArchiveAccess(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(storage.NewSnapshots(db), backend)
	t.Cleanup(func() { _ = objects.Close() })
	h, err := NewHandler(storage.NewCatalog(db, objects), objects, "sync-token", "import-token", []string{"scratch-1"})
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("synthetic archive object")
	objectPath := "/objects/" + fmt.Sprintf("%x", sha256.Sum256(payload))
	request := func(method, repo, path, token string, body []byte) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, InternalPrefix+repo+path, bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		if body != nil {
			req.Header.Set("Content-Type", "application/octet-stream")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	steps := []struct {
		method, path string
		body         []byte
		want         int
	}{
		{"PUT", "", nil, 201},
		{"PUT", objectPath, payload, 201},
		{"GET", objectPath, nil, 200},
	}
	for _, step := range steps {
		allowed := request(step.method, "scratch-2", step.path, "sync-token", step.body)
		if allowed.Code != step.want || step.method == "GET" && !bytes.Equal(allowed.Body.Bytes(), payload) {
			t.Fatalf("Sync %s %s: %d %s", step.method, step.path, allowed.Code, allowed.Body)
		}
		denied := request(step.method, "scratch-2", step.path, "import-token", step.body)
		if denied.Code != 403 {
			t.Fatalf("import %s %s: %d %s", step.method, step.path, denied.Code, denied.Body)
		}
		assertJSONFields(t, denied.Body.Bytes(), map[string]string{"code": `"PERMISSION_DENIED"`})
		for _, invalid := range []string{"scratch-01", "scratch-0", "scratch-9223372036854775808"} {
			w := request(step.method, invalid, step.path, "sync-token", step.body)
			if w.Code != 403 {
				t.Fatalf("Sync %s %s%s: %d %s", step.method, invalid, step.path, w.Code, w.Body)
			}
		}
	}
}
