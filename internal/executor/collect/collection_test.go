package collect

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/executor/upstream"
	"github.com/goplus/rescratch/internal/source/scratch"
)

func TestQueueBatchIsAtomicAndBoundsWorkers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	run := uuid.New()
	var mu sync.Mutex
	completed := map[int64]int{9: 1}
	queries := 0
	q := newProjectQueue(2, func(_ context.Context, _ uuid.UUID, ids []int64) (map[int64]archiveapi.CollectionResultStatus, error) {
		mu.Lock()
		defer mu.Unlock()
		queries++
		statuses := make(map[int64]archiveapi.CollectionResultStatus, len(ids))
		for _, id := range ids {
			statuses[id] = archiveapi.CollectionResultCollecting
			if completed[id] != 0 {
				statuses[id] = archiveapi.CollectionResultComplete
			}
		}
		return statuses, nil
	})
	if err := q.submitBatch(ctx, run, []readyProject{{ProjectTask: ProjectTask{ProjectID: 1}}, {ProjectTask: ProjectTask{ProjectID: 2}}, {ProjectTask: ProjectTask{ProjectID: 3}}}); !errors.Is(err, errQueueFull) || len(q.jobs) != 0 {
		t.Fatalf("oversized batch: %v, queued = %d", err, len(q.jobs))
	}
	if err := q.submitBatch(ctx, run, []readyProject{{ProjectTask: ProjectTask{ProjectID: 1}}, {ProjectTask: ProjectTask{ProjectID: 1}}, {ProjectTask: ProjectTask{ProjectID: 2}}, {ProjectTask: ProjectTask{ProjectID: 9}}}); err != nil {
		t.Fatal(err)
	}
	if queries != 2 {
		t.Fatalf("queries for two batches = %d", queries)
	}
	started := make(chan int64, 3)
	firstStarted := make(chan struct{})
	release := make(chan struct{})
	var running, peak atomic.Int32
	done := make(chan error, 1)
	go func() {
		claimed := false
		done <- q.run(ctx, run, 2, func(_ context.Context, _ uuid.UUID, _ int) ([]readyProject, error) {
			if claimed {
				return nil, nil
			}
			claimed = true
			return []readyProject{{ProjectTask: ProjectTask{ProjectID: 1}}, {ProjectTask: ProjectTask{ProjectID: 3}}}, nil
		}, func(ctx context.Context, _ uuid.UUID, task readyProject) error {
			n := running.Add(1)
			defer running.Add(-1)
			for prev := peak.Load(); n > prev && !peak.CompareAndSwap(prev, n); prev = peak.Load() {
			}
			started <- task.ProjectID
			if task.ProjectID == 1 {
				close(firstStarted)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-release:
				}
			} else {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-firstStarted:
				}
			}
			mu.Lock()
			completed[task.ProjectID]++
			mu.Unlock()
			return nil
		})
	}()
	for range 3 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("workers did not start all three tasks")
		}
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if peak.Load() != 2 || completed[1] != 1 || completed[2] != 1 || completed[3] != 1 || completed[9] != 1 {
		t.Fatalf("peak = %d, completed = %v", peak.Load(), completed)
	}
}

type testGate struct{ attempted atomic.Int64 }

func (g *testGate) Wait(context.Context) error                                          { g.attempted.Add(1); return nil }
func (*testGate) Observe(upstream.RequestAttempt, time.Duration) *upstream.ControlEvent { return nil }

type archiveFixture struct {
	mu  sync.Mutex
	sha map[string][]byte
	md5 map[string]Object
}

func TestSourceLayoutKeepsSB2EmbeddedAssets(t *testing.T) {
	data, err := os.ReadFile("../../../testdata/m1/scratch/project.sb2")
	if err != nil {
		t.Fatal(err)
	}
	name, assets, err := scratch.InspectSource(data)
	if err != nil || name != "sb2_zip" || len(assets) != 0 {
		t.Fatalf("Scratch 2 layout: format = %q, external assets = %v, error = %v", name, assets, err)
	}
	if _, _, err := scratch.InspectSource(data[:8]); err == nil {
		t.Fatal("truncated Scratch 2 archive accepted")
	}
}

func (*archiveFixture) EnsureRepo(context.Context, string) error { return nil }
func (a *archiveFixture) Check(_ context.Context, _ string, algorithm, digest string) (Object, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if algorithm == "md5" {
		obj, ok := a.md5[digest]
		return obj, ok, nil
	}
	data, ok := a.sha[digest]
	return objectOf(data), ok, nil
}
func (a *archiveFixture) Read(_ context.Context, _, sha string) ([]byte, bool, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	data, ok := a.sha[sha]
	return data, ok, nil
}
func (a *archiveFixture) Put(_ context.Context, _ string, obj Object, md5sum string, data []byte) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sha[obj.SHA256] = data
	if md5sum != "" {
		a.md5[md5sum] = obj
	}
	return nil
}

type unavailableArchive struct {
	Archive
	checks int
}

func (a *unavailableArchive) Check(context.Context, string, string, string) (Object, bool, error) {
	a.checks++
	return Object{}, false, errArchiveUnavailable
}

type unavailableAssetUpload struct{ Archive }

func (a unavailableAssetUpload) Put(ctx context.Context, repo string, obj Object, md5sum string, data []byte) error {
	if md5sum != "" {
		return errArchiveUnavailable
	}
	return a.Archive.Put(ctx, repo, obj, md5sum, data)
}

func TestSB3AssetReferenceFallback(t *testing.T) {
	data := []byte(`{"targets":[{"costumes":[{"assetId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","dataFormat":"svg"}],
		"sounds":[{"assetId":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","dataFormat":"wav"},
		{"md5ext":"../invalid","assetId":"cccccccccccccccccccccccccccccccc","dataFormat":"wav"}]}]}`)
	_, names, err := scratch.InspectSource(data)
	want := []string{"../invalid", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.svg", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.wav"}
	if err != nil || !slices.Equal(names, want) {
		t.Fatalf("asset references = %v, err = %v, want %v", names, err, want)
	}
}

func TestCollectorOffline(t *testing.T) {
	raw, err := os.ReadFile("../../../testdata/m1/scratch/project-a.json")
	if err != nil {
		t.Fatal(err)
	}
	_, names, err := scratch.InspectSource(raw)
	if err != nil || len(names) != 1 {
		t.Fatalf("fixture asset list: %v (%v)", names, err)
	}
	asset, err := os.ReadFile("../../../testdata/m1/scratch/assets/" + names[0])
	if err != nil {
		t.Fatal(err)
	}
	var thumbnail bytes.Buffer
	if err = png.Encode(&thumbnail, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	var oversizedThumbnail bytes.Buffer
	if err = png.Encode(&oversizedThumbnail, image.NewRGBA(image.Rect(0, 0, 4097, 1))); err != nil {
		t.Fatal(err)
	}
	svgThumbnail := []byte("<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"544\" height=\"404\"/>")
	unknownThumbnail := []byte("BM\x00\x00\x00\x00")

	for _, scenario := range []string{"direct-fallback", "reuse", "pending", "missing", "sb2-json", "bad-hash", "thumbnail", "invalid-reference", "forbidden", "private", "handoff", "expired-handoff", "archive-unavailable",
		"existing-not-found", "unshared-on-refresh", "unconfirmed-on-refresh", "wrong-metadata-id", "empty-source", "invalid-source", "missing-thumbnail-only", "asset-upload-unavailable",
		"truncated-thumbnail", "oversized-thumbnail", "dtd-thumbnail", "svg-thumbnail", "unknown-thumbnail", "asset-network-error", "project-network-error", "metadata-network-error", "thumbnail-network-error"} {
		t.Run(scenario, func(t *testing.T) {
			modified := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)
			archive := &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}
			endpoints := map[string]int{}
			requests := map[string]int{}
			var requestsMu sync.Mutex
			var assetStatus atomic.Int32
			assetStatus.Store(http.StatusOK)
			if scenario == "missing" || scenario == "sb2-json" {
				assetStatus.Store(http.StatusNotFound)
			}
			if scenario == "pending" {
				// 403 不属于临时故障，也构不成缺件确认，落在 ASSET_UNCONFIRMED。
				assetStatus.Store(http.StatusForbidden)
			}
			if scenario == "asset-network-error" {
				assetStatus.Store(http.StatusServiceUnavailable)
			}
			projectBytes := raw
			if scenario == "sb2-json" {
				projectBytes = fmt.Appendf(nil, `{"objName":"Stage","costumes":[{"baseLayerMD5":"%s","textLayerMD5":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.png"}],"children":[{"listName":"ignored"},{"objName":"Sprite","sounds":[{"md5":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.wav"}]}]}`, names[0])
			}
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				endpoint := strings.Split(r.URL.Path, "/")[1]
				requestsMu.Lock()
				requests[endpoint]++
				attempt := requests[endpoint]
				requestsMu.Unlock()
				switch endpoint {
				case "metadata":
					if scenario == "existing-not-found" {
						w.WriteHeader(http.StatusNotFound)
						return
					}
					if scenario == "metadata-network-error" {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					id := int64(0)
					_, _ = fmt.Sscan(path.Base(r.URL.Path), &id)
					if scenario == "wrong-metadata-id" || (scenario == "unconfirmed-on-refresh" && attempt > 1) {
						id++
					}
					public := scenario != "private" && (scenario != "unshared-on-refresh" || attempt == 1)
					_ = json.NewEncoder(w).Encode(map[string]any{
						"id": id, "public": public, "project_token": "token-never-persisted",
						"history": map[string]any{"modified": modified},
						"remix":   map[string]int64{"parent": 456, "root": 789},
					})
				case "project":
					if r.URL.Query().Get("token") != "token-never-persisted" {
						t.Error("missing token")
					}
					if scenario == "forbidden" || scenario == "unshared-on-refresh" || scenario == "unconfirmed-on-refresh" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					if scenario == "project-network-error" {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					if scenario == "empty-source" {
						return
					}
					if scenario == "invalid-source" {
						_, _ = w.Write([]byte("{"))
						return
					}
					if scenario == "invalid-reference" {
						_, _ = w.Write(bytes.ReplaceAll(raw, []byte(names[0]), []byte("../invalid")))
						return
					}
					_, _ = w.Write(projectBytes)
				case "asset", "backup":
					if scenario == "sb2-json" && strings.Contains(r.URL.Path, names[0]) {
						_, _ = w.Write(asset)
						return
					}
					w.WriteHeader(int(assetStatus.Load()))
					if scenario == "bad-hash" {
						_, _ = w.Write([]byte("incorrect"))
						return
					}
					_, _ = w.Write(asset)
				case "thumbnail":
					if scenario == "dtd-thumbnail" {
						_, _ = w.Write([]byte(`<!DOCTYPE svg><svg xmlns="http://www.w3.org/2000/svg"/>`))
						return
					}
					if scenario == "truncated-thumbnail" {
						_, _ = w.Write(thumbnail.Bytes()[:33])
						return
					}
					if scenario == "oversized-thumbnail" {
						_, _ = w.Write(oversizedThumbnail.Bytes())
						return
					}
					if scenario == "thumbnail" {
						// 404 是明确结论；临时故障另见 thumbnail-network-error。
						w.WriteHeader(http.StatusNotFound)
						return
					}
					if scenario == "thumbnail-network-error" {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					if scenario == "svg-thumbnail" {
						_, _ = w.Write(svgThumbnail)
						return
					}
					if scenario == "unknown-thumbnail" {
						_, _ = w.Write(unknownThumbnail)
						return
					}
					_, _ = w.Write(thumbnail.Bytes())
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer server.Close()
			var audit []upstream.RequestAttempt
			var auditMu sync.Mutex
			var result Result
			var state ProjectState
			stateCalls := 0
			gate := &testGate{}
			collector := Collector{
				Scratch: upstream.New(upstream.Config{
					Client:    server.Client(),
					Gate:      gate,
					Attempts:  2,
					MaxBytes:  1 << 20,
					Endpoints: (upstream.Endpoints{}).ForFixture(server.URL),
				}, func(_ context.Context, a upstream.RequestAttempt) error {
					auditMu.Lock()
					defer auditMu.Unlock()
					audit = append(audit, a)
					return nil
				}),
				Archive: archive, MetadataTTL: time.Minute,
				Planner: stateFunc(func(_ context.Context, id int64) (ProjectState, error) {
					stateCalls++
					state.RepoID = fmt.Sprintf("scratch-%d", id)
					return state, nil
				}),
				Publisher: publishFunc(func(_ context.Context, _ uuid.UUID, _ int64, r Result) error { result = r; return nil }),
			}
			var lastErr error
			process := func(id int64) {
				t.Helper()
				run := uuid.New()
				task := ProjectTask{ProjectID: id}
				if scenario == "handoff" || scenario == "expired-handoff" {
					checked, metadata, state, err := collector.Check(t.Context(), run, task)
					if err != nil || metadata == nil {
						t.Fatalf("pre-inspection = %v, %v", metadata, err)
					}
					task.Metadata = metadata
					if scenario == "expired-handoff" {
						task.Metadata.ObservedAt = time.Now().Add(-2 * collector.MetadataTTL)
					}
					lastErr = collector.resume(t.Context(), run, readyProject{ProjectTask: task, state: state, reason: checked.Reason})
				} else {
					lastErr = collector.Process(t.Context(), run, task)
				}
				err := lastErr
				var transient *upstream.Failure
				switch {
				case scenario == "archive-unavailable" || scenario == "asset-upload-unavailable":
					if !errors.Is(err, errArchiveUnavailable) {
						t.Fatalf("expected retryable storage error, got %v", err)
					}
				case errors.As(err, &transient):
					if result.Status != "" {
						t.Fatalf("upstream failure published a result: %+v", result)
					}
				case err != nil:
					t.Fatal(err)
				}
				requestsMu.Lock()
				for endpoint, count := range requests {
					endpoints[endpoint] = count
				}
				requestsMu.Unlock()
			}
			if scenario == "archive-unavailable" {
				file := File{Path: "project.json", Object: objectOf(raw)}
				state = ProjectState{Source: file, Files: []File{file}, VerifiedModified: &modified,
					Thumbnail: objectOf(thumbnail.Bytes()), ThumbnailModified: &modified}
				collector.Archive = &unavailableArchive{Archive: archive}
			}
			if scenario == "asset-upload-unavailable" {
				collector.Archive = unavailableAssetUpload{archive}
			}
			if scenario == "existing-not-found" || scenario == "unshared-on-refresh" {
				state.Exists = true
			}
			if scenario == "missing-thumbnail-only" {
				file := File{Path: "project.json", Object: objectOf(raw)}
				archive.sha[file.SHA256] = raw
				state = ProjectState{Exists: true, Source: file, Assets: names, VerifiedModified: &modified}
				archive.md5[names[0][:32]] = objectOf(asset)
			}
			if scenario == "direct-fallback" {
				w := Worker{collector: collector, DirectUploadMinBytes: 1, AssetUploadWorkers: 1, AssetBufferBytes: 1 << 20}
				w.ApplyExecutorLimits(0, 1)
				collector = w.collector
			}
			process(1001)
			switch scenario {
			case "direct-fallback":
				// An Archive without upload control must still support collection and repair.
				obj := objectOf(raw)
				if !bytes.Equal(archive.sha[obj.SHA256], raw) || !bytes.Equal(archive.sha[objectOf(asset).SHA256], asset) {
					t.Fatal("missing source or asset")
				}
				delete(archive.sha, obj.SHA256)
				src := archiveapi.Source{RepositoryFile: archiveapi.RepositoryFile{Path: "project.json", SHA256: obj.SHA256, Size: obj.Size}}
				body, err := json.Marshal(archiveapi.Publication{RepoID: "scratch-1001", Source: &src})
				if err != nil {
					t.Fatal(err)
				}
				w := Worker{collector: collector}
				key := upstream.RequestKey{Project: 1001}
				cancelled, cancel := context.WithCancel(t.Context())
				cancel()
				if ok, err := w.repairObjects(cancelled, key, body); ok || !errors.Is(err, context.Canceled) {
					t.Fatal(ok, err)
				}
				if ok, err := w.repairObjects(t.Context(), key, body); !ok || err != nil || !bytes.Equal(archive.sha[obj.SHA256], raw) {
					t.Fatal(ok, err)
				}
				if len(collector.uploadSlots) != 0 || len(collector.bodySlots) != 0 || !collector.bodyBytes.TryAcquire(1<<20) {
					t.Fatal("repair leaked upload budget")
				}
				collector.bodyBytes.Release(1 << 20)
			case "existing-not-found":
				if result.Status != archiveapi.CollectionResultInaccessible || !result.Gone || endpoints["metadata"] != 1 ||
					endpoints["project"] != 0 || len(audit) != 1 {
					t.Fatalf("existing project without source returned 404: %+v, %v", result, endpoints)
				}
			case "asset-upload-unavailable":
				if result.Status != "" || !bytes.Equal(archive.sha[objectOf(raw).SHA256], raw) ||
					endpoints["asset"] != 1 || endpoints["backup"] != 0 {
					t.Fatalf("unavailable asset upload: %+v, requests = %v", result, endpoints)
				}
			case "unshared-on-refresh":
				if result.Status != archiveapi.CollectionResultInaccessible || !result.Gone || result.Metadata != nil ||
					result.Modified != nil || endpoints["metadata"] != 2 || endpoints["project"] != 1 || endpoints["asset"] != 0 {
					t.Fatalf("unshared during token refresh: %+v, %v", result, endpoints)
				}
			case "unconfirmed-on-refresh", "wrong-metadata-id":
				wantProjectRequests := 0
				if scenario == "unconfirmed-on-refresh" {
					wantProjectRequests = 1
				}
				if result.Status != archiveapi.CollectionResultFailed || result.ErrorCode != "PUBLIC_STATUS_UNCONFIRMED" ||
					result.Metadata != nil || endpoints["project"] != wantProjectRequests || endpoints["asset"] != 0 {
					t.Fatalf("unconfirmed visibility: %+v, %v", result, endpoints)
				}
			case "empty-source":
				lastAttempt := audit[len(audit)-1]
				if result.Status != archiveapi.CollectionResultFailed || result.ErrorCode != "PROJECT_FILE_UNAVAILABLE" ||
					lastAttempt.ErrorCode == nil || *lastAttempt.ErrorCode != "EMPTY_PROJECT_FILE" || endpoints["project"] != 2 || len(archive.sha) != 0 {
					t.Fatalf("empty source: %+v, %v", result, endpoints)
				}
			case "invalid-source":
				if result.Status != archiveapi.CollectionResultFailed || result.ErrorCode != "INVALID_PROJECT_FILE" || len(archive.sha) != 0 {
					t.Fatalf("invalid source: %+v", result)
				}
			case "missing-thumbnail-only":
				if result.Status != archiveapi.CollectionResultComplete || result.Source != state.Source ||
					endpoints["metadata"] != 1 || endpoints["thumbnail"] != 1 || len(audit) != 2 || !bytes.Equal(archive.sha[result.Thumbnail.SHA256], thumbnail.Bytes()) {
					t.Fatalf("thumbnail-only repair: %+v, %v", result, endpoints)
				}
			case "archive-unavailable":
				if result.Status != "" || collector.Archive.(*unavailableArchive).checks != 1 || len(audit) != 1 {
					t.Fatalf("archive pre-inspection failure: %+v, requests = %v", result, endpoints)
				}
			case "sb2-json":
				if result.Status != archiveapi.CollectionResultPartial || result.FilesComplete || len(result.Missing) != 2 ||
					result.Missing[0].MD5Ext != "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.png" ||
					result.Missing[1].MD5Ext != "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb.wav" || len(result.Files) != 2 ||
					!bytes.Equal(archive.sha[result.Source.SHA256], projectBytes) {
					t.Fatalf("Scratch 2 JSON result: %+v", result)
				}
			case "handoff", "expired-handoff":
				want := 1
				if scenario == "expired-handoff" {
					want = 2
				}
				if stateCalls != want || endpoints["metadata"] != want || result.Status != archiveapi.CollectionResultComplete {
					t.Fatalf("handoff: state calls = %d, requests = %v, status = %s", stateCalls, endpoints, result.Status)
				}
			case "reuse":
				if result.Status != archiveapi.CollectionResultComplete || endpoints["asset"] != 1 {
					t.Fatalf("first run: %+v, %v", result, endpoints)
				}
				var snapshot struct {
					Remix struct{ Parent, Root int64 }
				}
				if err := json.Unmarshal(result.Metadata, &snapshot); err != nil || snapshot.Remix.Parent != 456 || snapshot.Remix.Root != 789 {
					t.Fatalf("snapshot remix = %+v, err = %v", snapshot.Remix, err)
				}
				process(1002)
				if result.Status != archiveapi.CollectionResultComplete || endpoints["asset"] != 1 {
					t.Fatalf("cross-project reuse: %+v, %v", result, endpoints)
				}
				state = ProjectState{Exists: true, RepoID: result.RepoID, VerifiedModified: &modified, Source: result.Source, Assets: result.Assets,
					Files: result.Files, Thumbnail: result.Thumbnail, ThumbnailModified: &modified}
				metadataCount := endpoints["metadata"]
				attemptCount := len(audit)
				process(1002)
				if !result.ReuseSnapshot || endpoints["metadata"] != metadataCount+1 || len(audit) != attemptCount+1 {
					t.Fatalf("unchanged project fetched more than metadata: %+v, %v", result, endpoints)
				}
			case "pending":
				if result.Status != archiveapi.CollectionResultFailed || !result.KeepPendingSource || result.Source.SHA256 == "" {
					t.Fatalf("temporary failure: %+v", result)
				}
				state.Pending = &PendingSourceRetry{RepoID: result.RepoID, SourceSHA256: result.Source.SHA256, Modified: &modified}
				assetStatus.Store(http.StatusOK)
				process(1001)
				if result.Status != archiveapi.CollectionResultComplete || endpoints["project"] != 1 {
					t.Fatalf("source not reused: %+v, %v", result, endpoints)
				}
			case "missing", "bad-hash":
				digest := fmt.Sprintf("%x", md5.Sum(asset))
				_, stored := archive.md5[digest]
				if result.Status != archiveapi.CollectionResultPartial || len(result.Missing) != 1 || stored || endpoints["backup"] != 2 {
					t.Fatalf("confirmed missing: %+v, %v", result, endpoints)
				}
			case "thumbnail":
				if result.Status != archiveapi.CollectionResultFailed || result.ErrorCode != "THUMBNAIL_UNAVAILABLE" || !result.FilesComplete {
					t.Fatalf("file completeness was lost: %+v", result)
				}
			case "truncated-thumbnail", "oversized-thumbnail", "dtd-thumbnail":
				lastAttempt := audit[len(audit)-1]
				if result.Status != archiveapi.CollectionResultFailed || result.ErrorCode != "THUMBNAIL_UNAVAILABLE" ||
					!result.FilesComplete || result.Thumbnail.SHA256 != "" || lastAttempt.ErrorCode == nil ||
					*lastAttempt.ErrorCode != "INVALID_THUMBNAIL" {
					t.Fatalf("invalid thumbnail: result = %+v, thumbnail = %v, last attempt = %+v", result, result.Thumbnail, lastAttempt)
				}
			case "svg-thumbnail":
				if result.Status != archiveapi.CollectionResultComplete || result.Thumbnail.SHA256 == "" ||
					!bytes.Equal(archive.sha[result.Thumbnail.SHA256], svgThumbnail) {
					t.Fatalf("SVG thumbnail: %+v", result)
				}
			case "unknown-thumbnail":
				if result.Status != archiveapi.CollectionResultComplete || result.Thumbnail.SHA256 == "" ||
					!bytes.Equal(archive.sha[result.Thumbnail.SHA256], unknownThumbnail) {
					t.Fatalf("unknown thumbnail: %+v", result)
				}
			case "invalid-reference":
				if result.ErrorCode != "INVALID_ASSET_REFERENCE" || len(archive.sha) != 0 || endpoints["asset"] != 0 {
					t.Fatalf("invalid asset: %+v, %v", result, endpoints)
				}
			case "forbidden":
				if result.ErrorCode != "PROJECT_FILE_FORBIDDEN" || endpoints["metadata"] != 2 || endpoints["project"] != 2 {
					t.Fatalf("refresh count: %+v, %v", result, endpoints)
				}
			case "private":
				if result.Status != archiveapi.CollectionResultInaccessible || result.Gone || len(audit) != 1 {
					t.Fatalf("private project: %+v, %v", result, endpoints)
				}
			case "asset-network-error", "project-network-error", "metadata-network-error", "thumbnail-network-error":
				// 临时故障只影响当前作品，交给任务级重试，不写终态。
				var failure *upstream.Failure
				if !errors.As(lastErr, &failure) || !strings.HasPrefix(failure.Code, "UPSTREAM_") {
					t.Fatalf("upstream failure not classified: %v", lastErr)
				}
			}
			if attempts := gate.attempted.Load(); attempts != int64(len(audit)) {
				t.Fatalf("gate count = %d, audit count = %d", attempts, len(audit))
			}
			audited, _ := json.Marshal(audit)
			if bytes.Contains(audited, []byte("token-never-persisted")) || bytes.Contains(result.Metadata, []byte("token-never-persisted")) {
				t.Fatal("token persisted")
			}
		})
	}
}
