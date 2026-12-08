package archivehttp_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/archive/postgres/catalog"
	"github.com/goplus/rescratch/internal/testpostgres"
)

// TestExampleArchivePublication runs the integration guide against the real archive.
func TestExampleArchivePublication(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(storage.NewSnapshots(db), backend)
	t.Cleanup(func() { objects.Close() })
	handler, err := archivehttp.NewHandlerWithReader(catalog.New(db, objects), objects, "publisher", "", "reader", nil)
	if err != nil {
		t.Fatal(err)
	}
	archive := httptest.NewServer(handler)
	t.Cleanup(archive.Close)
	request := func(method, path, token, contentType string, body []byte, want int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, archive.URL+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", contentType)
		resp, err := archive.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != want {
			t.Fatalf("%s %s: HTTP %d %s (%v)", method, path, resp.StatusCode, data, err)
		}
		t.Logf("%s %s -> %d", method, path, resp.StatusCode)
		return data
	}
	const project = "/internal/v1/catalog/projects/84001"
	const repo = "/internal/v1/repos/scratch-84001"
	const publication = project + "/publications/example-1"
	const jsonType = "application/json"
	var state archiveapi.State
	data := request("GET", project+"/sync-state", "reader", "", nil, 200)
	if err := json.Unmarshal(data, &state); err != nil || state.Exists || state.RepoID != "scratch-84001" || state.Head != nil {
		t.Fatalf("initial state: %s", data)
	}
	request("PUT", repo, "publisher", "", nil, 201)
	source := []byte(`{"targets":[]}`)
	digest := fmt.Sprintf("%x", sha256.Sum256(source))
	check := []byte(fmt.Sprintf(`{"objects":[{"algorithm":"sha256","digest":"%s"}]}`, digest))
	var inventory archiveapi.ObjectCheckResponse
	data = request("POST", repo+"/objects/check", "publisher", jsonType, check, 200)
	if err := json.Unmarshal(data, &inventory); err != nil || len(inventory.Missing) != 1 || inventory.Missing[0].Digest != digest {
		t.Fatalf("check: %s", data)
	}
	request("PUT", repo+"/objects/"+digest, "publisher", "application/octet-stream", source, 201)
	file := fmt.Sprintf(`"path":"project.json","sha256":"%s","size":%d`, digest, len(source))
	body := []byte(fmt.Sprintf(`{"observedAt":"2026-01-01T00:00:00Z","repoId":"scratch-84001","result":"ok","collectionStatus":"complete","metadata":{"id":84001,"public":true},"source":{"format":"scratch3_json",%s},"snapshot":{"kind":"replace","expectedHead":null,"files":[{%s}]}}`, file, file))
	created := request("PUT", publication, "publisher", jsonType, body, 201)
	var receipt archiveapi.Receipt
	if err := json.Unmarshal(created, &receipt); err != nil || receipt.PublicationID != "example-1" || receipt.VersionID == nil || *receipt.VersionID != digest || receipt.CommitID == nil || *receipt.CommitID == "" {
		t.Fatalf("receipt: %s", created)
	}
	if got := request("GET", publication, "reader", "", nil, 200); !bytes.Equal(got, created) {
		t.Fatalf("stored receipt: %s", got)
	}
	if replay := request("PUT", publication, "publisher", jsonType, body, 200); !bytes.Equal(replay, created) {
		t.Fatalf("replay: %s", replay)
	}
}
