package executorarchive_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/executor/collect"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func objectOf(data []byte) archiveapi.Object {
	return archiveapi.Object{SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Size: int64(len(data))}
}

func upstreamGate(t *testing.T) *collect.RateGate {
	t.Helper()
	gate, err := collect.NewRateGate(1000)
	if err != nil {
		t.Fatal(err)
	}
	return gate
}

func scratchFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("../../../testdata/m1/scratch", name))
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestCollectorWithStorage(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(storage.NewSnapshots(db), backend)
	defer objects.Close()
	const token = "local-integration-token"
	handler, err := archivehttp.NewStorageHandler(objects, token, []string{"scratch-1", "scratch-2"})
	if err != nil {
		t.Fatal(err)
	}
	archiveServer := httptest.NewTLSServer(handler)
	defer archiveServer.Close()
	archive := archiveapi.RepositoryClient{Client: archiveServer.Client(), BaseURL: archiveServer.URL, Token: token, MaxObjectBytes: 1 << 20}

	source := scratchFixture(t, "project-a.json")
	const assetName = "4e93aeb2c90fa41236c48d267cd5d4c5.svg"
	asset := scratchFixture(t, filepath.Join("assets", assetName))
	assetRequests := 0
	gate := upstreamGate(t)
	fixtureServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metadata/1", "/metadata/2":
			fmt.Fprintf(w, `{"id":%s,"public":true,"history":{"modified":"2026-01-01T00:00:00Z"}}`, filepath.Base(r.URL.Path))
		case "/project/1", "/project/2":
			_, _ = w.Write(source)
		case "/asset/" + assetName + "/get/":
			_, _ = w.Write(asset)
		default:
			t.Errorf("unexpected Scratch request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer fixtureServer.Close()
	modified := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var result collect.Result
	collector := collect.Collector{
		Scratch: scratch.New(scratch.Config{
			Client:   fixtureServer.Client(),
			Gate:     gate,
			Attempts: 1,
			MaxBytes: 1 << 20,
			Endpoints: scratch.Endpoints{ProjectHost: "127.0.0.1",
				Metadata: fixtureServer.URL + "/metadata", Project: fixtureServer.URL + "/project", Asset: fixtureServer.URL + "/asset"},
		}, func(_ context.Context, attempt scratch.RequestAttempt) error {
			if attempt.EndpointKind == archiveapi.EndpointAsset {
				assetRequests++
			}
			return nil
		}),
		Archive: archive,
		Planner: stateFunc(func(_ context.Context, id int64) (collect.ProjectState, error) {
			return collect.ProjectState{RepoID: fmt.Sprintf("scratch-%d", id), Thumbnail: objectOf([]byte("stored thumbnail")), ThumbnailModified: &modified}, nil
		}),
		Publisher: publishFunc(func(_ context.Context, _ uuid.UUID, _ int64, r collect.Result) error {
			result = r
			return nil
		}),
		MetadataTTL: time.Minute,
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, id := range []int64{1, 2} {
		if err := collector.Process(ctx, uuid.New(), collect.ProjectTask{ProjectID: id}); err != nil {
			t.Fatalf("collect project %d: %v", id, err)
		}
		if result.Status != archiveapi.CollectionResultComplete || !result.FilesComplete || result.RepoID != fmt.Sprintf("scratch-%d", id) ||
			len(result.Files) != 2 || result.Source.Object != objectOf(source) || result.Files[1] != (collect.File{Path: assetName, Object: objectOf(asset)}) {
			t.Fatalf("project %d archive result: %+v", id, result)
		}
		for index, want := range [][]byte{source, asset} {
			got, found, err := archive.Read(ctx, result.RepoID, result.Files[index].SHA256)
			if err != nil || !found || !bytes.Equal(got, want) {
				t.Fatalf("read %s from %s: found = %v, bytes = %d, err = %v", result.Files[index].Path, result.RepoID, found, len(got), err)
			}
		}
		if assetRequests != 1 {
			t.Fatalf("after project %d: Scratch asset requests = %d, want 1", id, assetRequests)
		}
	}
}

type stateFunc func(context.Context, int64) (collect.ProjectState, error)

func (f stateFunc) State(ctx context.Context, id int64) (collect.ProjectState, error) {
	return f(ctx, id)
}

type publishFunc func(context.Context, uuid.UUID, int64, collect.Result) error

func (f publishFunc) Publish(ctx context.Context, run uuid.UUID, id int64, r collect.Result) error {
	return f(ctx, run, id, r)
}
