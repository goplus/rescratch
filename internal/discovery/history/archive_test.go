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
		if r.URL.Path == archive.CurrentVersionsPath {
			checks.Add(1)
			json.NewEncoder(w).Encode([]archive.State{{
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
			}})
			return
		}
		t.Error("unexpected request")
	}))
	defer server.Close()
	reader := ArchiveReader{Client: archive.Client{Repository: archive.RepositoryClient{
		BaseURL: server.URL,
		Client:  server.Client(),
		Token:   "test",
	}}}
	if current, err := reader.CurrentArchive(t.Context(), 1, now.Add(time.Hour)); err != nil || current != nil || checks.Load() != 1 {
		t.Fatal(current, err)
	}
	current, err := reader.CurrentArchive(t.Context(), 1, now)
	if err != nil || current == nil || current.Complete || current.Errors[d.AssetMD5Ext(asset)] != d.RepairLost || checks.Load() != 2 {
		t.Fatal(current, err)
	}
}

func TestCurrentArchives(t *testing.T) {
	now := time.Now().UTC()
	hash := strings.Repeat("a", 64)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var ids []int64
		if r.URL.Path != archive.CurrentVersionsPath || r.Method != "POST" || json.NewDecoder(r.Body).Decode(&ids) != nil || len(ids) != 2 {
			t.Error("unexpected request")
			http.Error(w, "bad request", 400)
			return
		}
		var states []archive.State
		for _, id := range ids {
			states = append(states, archive.State{ProjectID: id, RepoID: "repo", Current: &archive.Version{Modified: &now, Complete: true, VersionID: hash, Source: archive.Source{RepositoryFile: archive.RepositoryFile{SHA256: hash}}}})
		}
		json.NewEncoder(w).Encode(states)
	}))
	defer server.Close()
	reader := ArchiveReader{Client: archive.Client{Repository: archive.RepositoryClient{BaseURL: server.URL, Client: server.Client(), Token: "test"}}}
	got, err := reader.CurrentArchives(t.Context(), map[d.ProjectID]time.Time{1: now, 2: now.Add(time.Minute)})
	if err != nil || len(got) != 1 || got[1] == nil || !got[1].Complete {
		t.Fatal(got, err)
	}
}

func TestOnDemandState(t *testing.T) {
	v := &archive.Version{VersionID: strings.Repeat("a", 64), OnDemand: true}
	got, err := versionResult(v)
	if err != nil || !got.SourceReady() || got.Complete {
		t.Fatal(got, err)
	}
	v.Complete = true
	if _, err := versionResult(v); err == nil {
		t.Fatal("ambiguous state")
	}
}
