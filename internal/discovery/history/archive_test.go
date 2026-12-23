package history

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	d "github.com/goplus/rescratch/internal/discovery"
)

func TestCurrentArchiveRequiresMatchingSource(t *testing.T) {
	now := time.Now().UTC()
	hash := strings.Repeat("a", 64)
	asset := "0123456789abcdef0123456789abcdef.png"
	var checks atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/sync-state") {
			json.NewEncoder(w).Encode(archive.State{
				ProjectID: 1,
				RepoID:    "scratch-1",
				Exists:    true,
				Current: &archive.Version{
					VersionID: hash,
					Modified:  &now,
					Source:    archive.Source{RepositoryFile: archive.RepositoryFile{SHA256: hash}},
					Assets: []archive.Asset{{
						MD5Ext: asset,
						Status: archivebase.VersionAssetStatusLost,
					}},
				},
			})
			return
		}
		if !strings.HasSuffix(r.URL.Path, "/objects/check") {
			http.NotFound(w, r)
			return
		}
		checks.Add(1)
		json.NewEncoder(w).Encode(archive.ObjectCheckResponse{
			Available: []archive.AvailableObject{{
				ObjectQuery: archive.ObjectQuery{
					Algorithm: "sha256",
					Digest:    hash,
				},
				Object: archive.Object{SHA256: hash},
			}},
		})
	}))
	defer server.Close()
	reader := ArchiveReader{Client: archive.Client{Repository: archive.RepositoryClient{
		BaseURL: server.URL,
		Client:  server.Client(),
		Token:   "test",
	}}}
	if current, err := reader.CurrentArchive(t.Context(), 1, now.Add(time.Hour)); err != nil || current != nil || checks.Load() != 0 {
		t.Fatal(current, err)
	}
	current, err := reader.CurrentArchive(t.Context(), 1, now)
	if err != nil || current == nil || current.Complete || current.Errors[d.AssetMD5Ext(asset)] != d.RepairLost || checks.Load() != 1 {
		t.Fatal(current, err)
	}
}
