package archivehttp

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	repositorytest "github.com/goplus/rescratch/api/archive/testdata"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	"github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
)

type objectBackend = archive.Backend

func newSnapshotTestDB(t *testing.T) *sql.DB { return testpostgres.New(t, "../../../migrations") }

type checkBackend struct {
	objectBackend
	checkObject func(context.Context, string, int64) error
}

func (b checkBackend) Check(ctx context.Context, key string, size int64) error {
	return b.checkObject(ctx, key, size)
}

func TestLocalStorageHTTP(t *testing.T) {
	db := newSnapshotTestDB(t)
	snapshots := postgres.NewSnapshots(db)
	dir := t.TempDir()
	backend, err := blob.OpenLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	objects := postgres.NewObjects(snapshots, backend)
	t.Cleanup(func() { _ = objects.Close() })
	const token = "test-service-token"
	handler, err := NewStorageHandler(objects, token, []string{"generic", "source", "target", "contract"})
	if err != nil {
		t.Fatal(err)
	}
	restricted, err := NewStorageHandler(objects, token, []string{"target"})
	if err != nil {
		t.Fatal(err)
	}

	request := func(h http.Handler, method, route, authorization, contentType, md5Digest string, body []byte, status int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, InternalPrefix+route, bytes.NewReader(body))
		if authorization != "" {
			r.Header.Set("Authorization", "Bearer "+authorization)
		}
		if contentType != "" {
			r.Header.Set("Content-Type", contentType)
		}
		if md5Digest != "" {
			r.Header.Set("X-Content-MD5", md5Digest)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s: status %d, want %d: %s", method, route, w.Code, status, w.Body)
		}
		return w
	}
	send := func(method, route string, body []byte, status int) *httptest.ResponseRecorder {
		t.Helper()
		contentType := ""
		if body != nil {
			contentType = "application/json"
		}
		return request(handler, method, route, token, contentType, "", body, status)
	}
	upload := func(repo, digest, md5Digest string, body []byte, status int) *httptest.ResponseRecorder {
		t.Helper()
		return request(handler, "PUT", repo+"/objects/"+digest, token, "application/octet-stream", md5Digest, body, status)
	}
	jsonBody := func(v any) []byte {
		t.Helper()
		body, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	fixture := func(name string) (archiveapi.RepositoryFile, []byte) {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("../../../testdata/m1/storage", name))
		if err != nil {
			t.Fatal(err)
		}
		return archiveapi.RepositoryFile{Path: name, SHA256: fmt.Sprintf("%x", sha256.Sum256(raw)), Size: int64(len(raw))}, raw
	}
	commit := func(operation string, head *string, files []archiveapi.RepositoryFile, status int) archiveapi.CommitReceipt {
		t.Helper()
		w := send("PUT", "generic/operations/"+operation, jsonBody(map[string]any{
			"mode": "main", "expectedHead": head, "files": files,
		}), status)
		var receipt archiveapi.CommitReceipt
		if err := json.Unmarshal(w.Body.Bytes(), &receipt); err != nil {
			t.Fatal(err)
		}
		return receipt
	}

	send("PUT", "contract", nil, 201)
	upload("contract", repositorytest.EmptySHA, "", []byte{}, 201)
	for _, sample := range repositorytest.Exchanges {
		w := send(sample.Method, "contract"+sample.Path, []byte(sample.Request), sample.Status)
		got := w.Body.String()
		if sample.Status == http.StatusCreated {
			var receipt archiveapi.CommitReceipt
			if err := json.Unmarshal(w.Body.Bytes(), &receipt); err != nil || receipt.CommitID == "" {
				t.Fatalf("missing commit ID: %s", got)
			}
			got = strings.ReplaceAll(got, receipt.CommitID, "commit-id")
		}
		if sample.Status >= 400 {
			id := w.Header().Get("X-Request-ID")
			if id == "" {
				t.Fatalf("missing request ID: %s", got)
			}
			got = strings.ReplaceAll(got, id, "request-id")
		}
		repositorytest.CheckJSON(t, got, sample.Response)
	}

	w := request(handler, "PUT", "generic", "", "", "", nil, 401)
	if w.Header().Get("WWW-Authenticate") != "Bearer" {
		t.Fatal("missing Bearer challenge")
	}
	request(restricted, "PUT", "source", token, "", "", nil, 403)
	send("PUT", "generic", nil, 201)
	send("PUT", "generic", nil, 200)
	head := send("GET", "generic/refs/heads/main", nil, 200)
	if strings.TrimSpace(head.Body.String()) != `{"commitId":null}` {
		t.Fatalf("empty ref: %s", head.Body)
	}

	oldFile, oldBytes := fixture("nested/a&b.txt")
	newFile, newBytes := fixture("nested/replacement.txt")
	binary, binaryBytes := fixture("raw.bin")
	md5Digest := fmt.Sprintf("%x", md5.Sum(binaryBytes))
	upload("generic", oldFile.SHA256, "", oldBytes, 201)
	upload("generic", oldFile.SHA256, fmt.Sprintf("%x", md5.Sum(oldBytes)), oldBytes, 204)
	upload("generic", oldFile.SHA256, "", oldBytes, 204)
	w = upload("generic", binary.SHA256, strings.Repeat("f", 32), binaryBytes, 400)
	if !strings.Contains(w.Body.String(), "OBJECT_HASH_MISMATCH") {
		t.Fatalf("MD5 mismatch: %s", w.Body)
	}
	send("GET", "generic/objects/"+binary.SHA256, nil, 404)
	upload("generic", binary.SHA256, md5Digest, binaryBytes, 201)
	originalFiles := []archiveapi.RepositoryFile{binary, oldFile}
	first := commit("first", nil, originalFiles, 201)
	upload("generic", newFile.SHA256, "", newBytes, 201)
	newFile.Path = oldFile.Path
	second := commit("second", &first.CommitID, []archiveapi.RepositoryFile{newFile}, 201)
	if first.CommitID == "" || first.CommitID == second.CommitID {
		t.Fatal("commit identifiers are missing or reused")
	}
	if replay := commit("first", nil, []archiveapi.RepositoryFile{oldFile, binary}, 200); !bytes.Equal(jsonBody(first), jsonBody(replay)) {
		t.Fatalf("replayed receipt changed: %+v", replay)
	}

	for _, tc := range []struct {
		name, method, route, body string
		status                    int
		code                      string
	}{
		{"invalid repo", "PUT", "invalid!", "", 400, "INVALID_ARGUMENT"},
		{"unexpected create body", "PUT", "generic", "{}", 400, "INVALID_ARGUMENT"},
		{"missing repo", "GET", "source/refs/heads/main", "", 404, "REPO_NOT_FOUND"},
		{"object in missing repo", "GET", "source/objects/" + oldFile.SHA256, "", 404, "REPO_NOT_FOUND"},
		{"invalid digest", "GET", "generic/objects/not-a-digest", "", 400, "INVALID_ARGUMENT"},
		{"unknown check field", "POST", "generic/objects/check", `{"objects":[],"extra":true}`, 400, "INVALID_ARGUMENT"},
		{"null queries", "POST", "generic/objects/check", `{"objects":null}`, 400, "INVALID_ARGUMENT"},
		{"missing queries", "POST", "generic/objects/check", `{}`, 400, "INVALID_ARGUMENT"},
		{"invalid check digest", "POST", "generic/objects/check", `{"objects":[{"algorithm":"md5","digest":"bad"}]}`, 400, "INVALID_ARGUMENT"},
		{"check in missing repo", "POST", "source/objects/check", `{"objects":[]}`, 404, "REPO_NOT_FOUND"},
		{"missing parent field", "PUT", "generic/operations/invalid", `{"mode":"detached","files":[]}`, 400, "INVALID_ARGUMENT"},
		{"both parent fields", "PUT", "generic/operations/invalid", `{"mode":"main","expectedHead":null,"parentCommitId":null,"files":[]}`, 400, "INVALID_ARGUMENT"},
		{"no file size", "PUT", "generic/operations/invalid", `{"mode":"detached","parentCommitId":null,"files":[{"path":"file","sha256":"` + oldFile.SHA256 + `"}]}`, 400, "INVALID_ARGUMENT"},
		{"null file size", "PUT", "generic/operations/invalid", `{"mode":"detached","parentCommitId":null,"files":[{"path":"file","sha256":"` + oldFile.SHA256 + `","size":null}]}`, 400, "INVALID_ARGUMENT"},
		{"unregistered object", "PUT", "generic/operations/unregistered", `{"mode":"detached","parentCommitId":null,"files":[{"path":"file","sha256":"` + strings.Repeat("0", 64) + `","size":0}]}`, 409, "OBJECT_REQUIRED"},
		{"operation ID mismatch", "PUT", "generic/operations/first", `{"mode":"main","expectedHead":null,"files":[]}`, 409, "OPERATION_MISMATCH"},
		{"stale ref", "PUT", "generic/operations/stale", `{"mode":"main","expectedHead":null,"files":[]}`, 409, "REF_CONFLICT"},
		{"missing commit", "GET", "generic/commits/absent/files", "", 404, "COMMIT_NOT_FOUND"},
		{"missing file query", "GET", "generic/commits/" + first.CommitID + "/file", "", 400, "INVALID_ARGUMENT"},
		{"invalid file path", "GET", "generic/commits/" + first.CommitID + "/file?path=..%2Foutside", "", 400, "INVALID_ARGUMENT"},
		{"file from missing commit", "GET", "generic/commits/absent/file?path=file", "", 404, "COMMIT_NOT_FOUND"},
	} {
		var raw []byte
		if tc.body != "" {
			raw = []byte(tc.body)
		}
		w := send(tc.method, tc.route, raw, tc.status)
		var result struct {
			Code      string
			RequestID string
			Details   struct{ CurrentHead string }
		}
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if result.Code != tc.code || result.RequestID == "" || result.RequestID != w.Header().Get("X-Request-ID") {
			t.Fatalf("%s: unexpected error response: %s", tc.name, w.Body)
		}
		if tc.code == "REF_CONFLICT" && result.Details.CurrentHead != second.CommitID {
			t.Fatalf("conflict did not return the current head: %s", w.Body)
		}
	}
	detached := send("PUT", "generic/operations/detached", []byte(`{"mode":"detached","parentCommitId":null,"files":[]}`), 201)
	var detachedReceipt archiveapi.CommitReceipt
	if err := json.Unmarshal(detached.Body.Bytes(), &detachedReceipt); err != nil || detachedReceipt.CommitID == "" || detachedReceipt.Ref != nil {
		t.Fatalf("invalid detached receipt: %s (%v)", detached.Body, err)
	}
	if w := send("GET", "generic/refs/heads/main", nil, 200); !strings.Contains(w.Body.String(), second.CommitID) {
		t.Fatalf("failed and detached operations changed main: %s", w.Body)
	}

	commitFile := func(id, filename string) string {
		return "generic/commits/" + id + "/file?path=" + url.QueryEscape(filename)
	}
	old := send("GET", commitFile(first.CommitID, oldFile.Path), nil, 200)
	if !bytes.Equal(old.Body.Bytes(), oldBytes) || old.Header().Get("Content-Type") != "application/octet-stream" {
		t.Fatal("old snapshot did not return the original bytes")
	}
	if updated := send("GET", commitFile(second.CommitID, oldFile.Path), nil, 200); !bytes.Equal(updated.Body.Bytes(), newBytes) {
		t.Fatal("replacement was not returned")
	}
	send("GET", commitFile(second.CommitID, binary.Path), nil, 404)
	files := send("GET", "generic/commits/"+first.CommitID+"/files", nil, 200)
	if !bytes.Equal(bytes.TrimSpace(files.Body.Bytes()), jsonBody(map[string][]archiveapi.RepositoryFile{"files": {oldFile, binary}})) {
		t.Fatalf("old manifest: %s", files.Body)
	}

	assetPath := filepath.Join(dir, "repository", binary.SHA256[:2], binary.SHA256)
	assetRoute := commitFile(first.CommitID, binary.Path)
	corrupted := bytes.Clone(binaryBytes)
	corrupted[0] ^= 1
	if err := os.WriteFile(assetPath, corrupted, 0600); err != nil {
		t.Fatal(err)
	}
	upload("generic", binary.SHA256, md5Digest, binaryBytes, 204)
	if repaired := send("GET", assetRoute, nil, 200); !bytes.Equal(repaired.Body.Bytes(), binaryBytes) {
		t.Error("old snapshot still contains the corrupted bytes after repair")
	}

	if err := os.Remove(assetPath); err != nil {
		t.Fatal(err)
	}
	send("GET", assetRoute, nil, 503)
	body := jsonBody(map[string]any{
		"mode": "detached", "parentCommitId": first.CommitID, "files": originalFiles,
	})
	const operation = "generic/operations/after-missing-download"
	rejectedAfterDownload := send("PUT", operation, body, 409)
	if !strings.Contains(rejectedAfterDownload.Body.String(), "OBJECT_REQUIRED") {
		t.Fatalf("unexpected commit error: %s", rejectedAfterDownload.Body)
	}
	upload("generic", binary.SHA256, md5Digest, binaryBytes, 204)
	send("PUT", operation, body, 201)
	if repaired := send("GET", assetRoute, nil, 200); !bytes.Equal(repaired.Body.Bytes(), binaryBytes) {
		t.Fatal("repaired object bytes changed")
	}

	send("PUT", "source", nil, 201)
	send("PUT", "target", nil, 201)
	upload("source", binary.SHA256, md5Digest, binaryBytes, 201)
	check := jsonBody(map[string][]archiveapi.ObjectQuery{"objects": {{Algorithm: archivebase.HashAlgorithmMD5, Digest: md5Digest}}})
	missing := request(restricted, "POST", "target/objects/check", token, "application/json", "", check, 200)
	if !strings.Contains(missing.Body.String(), `"available":[]`) || strings.Contains(missing.Body.String(), binary.SHA256) {
		t.Fatalf("private candidate was disclosed: %s", missing.Body)
	}
	send("GET", "target/objects/"+binary.SHA256, nil, 404)
	available := send("POST", "target/objects/check", check, 200)
	if !strings.Contains(available.Body.String(), binary.SHA256) {
		t.Fatalf("authorized candidate was not reusable: %s", available.Body)
	}
	if reused := send("GET", "target/objects/"+binary.SHA256, nil, 200); !bytes.Equal(reused.Body.Bytes(), binaryBytes) {
		t.Fatal("reused object bytes changed")
	}

	// 同一 SHA-256 在两仓可指向不同类型的物理对象。
	upload("target", oldFile.SHA256, "", oldBytes, 201)
	upload("source", oldFile.SHA256, fmt.Sprintf("%x", md5.Sum(oldBytes)), oldBytes, 201)
	physical := filepath.Join(dir, "repository", oldFile.SHA256[:2], oldFile.SHA256)
	if err := os.Remove(physical); err != nil {
		t.Fatal(err)
	}
	missingQuery := archiveapi.ObjectQuery{Algorithm: archivebase.HashAlgorithmSHA256, Digest: oldFile.SHA256}
	availableQuery := archiveapi.ObjectQuery{Algorithm: archivebase.HashAlgorithmMD5, Digest: md5Digest}
	batch := jsonBody(map[string][]archiveapi.ObjectQuery{"objects": {missingQuery, availableQuery}})
	checkBatch := func(wantAvailable, wantMissing int) {
		t.Helper()
		w := send("POST", "target/objects/check", batch, 200)
		var result archiveapi.ObjectCheckResponse
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if len(result.Available) != wantAvailable || len(result.Missing) != wantMissing {
			t.Fatalf("unexpected check result: %s", w.Body)
		}
		if wantMissing == 1 && (result.Missing[0] != missingQuery || result.Available[0].ObjectQuery != availableQuery) {
			t.Fatalf("wrong object marked missing: %s", w.Body)
		}
	}
	checkBatch(1, 1)
	upload("target", oldFile.SHA256, "", oldBytes, 204)
	checkBatch(2, 0)

	if err := os.Truncate(physical, 0); err != nil {
		t.Fatal(err)
	}
	checkBatch(1, 1)
	commitBody := jsonBody(map[string]any{
		"mode": "main", "expectedHead": nil, "files": []archiveapi.RepositoryFile{oldFile},
	})
	rejected := send("PUT", "target/operations/repair", commitBody, 409)
	if !strings.Contains(rejected.Body.String(), "OBJECT_REQUIRED") {
		t.Fatalf("damaged object accepted by commit validation: %s", rejected.Body)
	}
	send("GET", "target/objects/"+oldFile.SHA256, nil, 503)
	upload("target", oldFile.SHA256, "", oldBytes, 204)
	checkBatch(2, 0)
	committed := send("PUT", "target/operations/repair", commitBody, 201)
	var repairedReceipt archiveapi.CommitReceipt
	if err := json.Unmarshal(committed.Body.Bytes(), &repairedReceipt); err != nil {
		t.Fatal(err)
	}
	read := send("GET", "target/commits/"+repairedReceipt.CommitID+"/file?path="+url.QueryEscape(oldFile.Path), nil, 200)
	if !bytes.Equal(read.Body.Bytes(), oldBytes) {
		t.Fatal("repaired snapshot did not return the original bytes")
	}

	const limit = 500 * time.Millisecond
	timedHTTP := &storageHTTP{
		objects: objects, access: NewAccess(map[string]string{"repository": token}, []string{"target"}, nil),
		jsonTimeout: limit,
	}
	original := backend
	cancelled := false
	timedHTTP.objects = postgres.NewObjects(snapshots, checkBackend{
		objectBackend: original,
		checkObject: func(ctx context.Context, _ string, _ int64) error {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) > limit {
				t.Fatal("backend check did not receive a request deadline")
			}
			<-ctx.Done()
			cancelled = errors.Is(ctx.Err(), context.DeadlineExceeded)
			return ctx.Err()
		},
	})
	timedOut := request(timedHTTP.routes(), "POST", "target/objects/check", token, "application/json", "", batch, 503)
	if !cancelled || !strings.Contains(timedOut.Body.String(), `"code":"STORAGE_UNAVAILABLE"`) {
		t.Fatalf("expected timeout to cancel backend check and return 503: %s", timedOut.Body)
	}
}

type routeOwnerStore struct{ PartnerStore }

func (routeOwnerStore) AuthenticatePartner(context.Context, []byte) (archive.Partner, error) {
	return archive.Partner{ID: "app"}, nil
}
func (routeOwnerStore) CheckOwner(_ context.Context, id, repo string) error {
	if id == "app" {
		return archive.ErrPartnerDenied
	}
	return fmt.Errorf("lookup %s: %w", repo, archive.ErrRepoAbsent)
}

func TestRepositoryModes(t *testing.T) {
	h := storageHTTP{partners: routeOwnerStore{}, access: NewAccess(map[string]string{"service": "test"}, []string{"demo"}, nil)}
	endpoint := func(w http.ResponseWriter, _ *http.Request, _, _ string) error {
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
		status  int
	}{
		{"create with wrapped absence", h.handle(ArchiveOperation, repoCreate, endpoint), 204},
		{"write requires existing repo", h.handle(ArchiveOperation, repoWrite, endpoint), 404},
		{"partner write checks ownership", h.partner(repoWrite, endpoint), 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/repos/demo", nil)
			req.Header.Set("Authorization", "Bearer test")
			req.SetPathValue("repoId", "demo")
			w := httptest.NewRecorder()
			tc.handler(w, req)
			if w.Code != tc.status {
				t.Fatalf("status %d, want %d", w.Code, tc.status)
			}
		})
	}
}
