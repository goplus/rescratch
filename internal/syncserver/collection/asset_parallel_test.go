package collection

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
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	runmodel "github.com/goplus/rescratch/internal/syncserver/run"
)

const parallelProject int64 = 382035329

// parallelUpstream 提供可计数的 Scratch 端点，用于观察作品内部的素材并发。
type parallelUpstream struct {
	names       []string
	data        map[string][]byte
	projectJSON []byte
	thumbnail   []byte
	delay       time.Duration
	slowName    string
	missing     map[string]bool

	mu       sync.Mutex
	hits     map[string]int
	running  atomic.Int32
	peak     atomic.Int32
	projectN atomic.Int32
}

func newParallelUpstream(t *testing.T, count int, delay time.Duration) *parallelUpstream {
	t.Helper()
	up := &parallelUpstream{data: map[string][]byte{}, hits: map[string]int{}, delay: delay, missing: map[string]bool{}}
	var buffer bytes.Buffer
	if err := png.Encode(&buffer, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	up.thumbnail = buffer.Bytes()
	targets := make([]map[string]any, 0, count)
	for i := range count {
		content := fmt.Appendf(nil, "asset-%d", i)
		name := fmt.Sprintf("%x.svg", md5.Sum(content))
		up.data[name] = content
		up.names = append(up.names, name)
		targets = append(targets, map[string]any{"costumes": []map[string]any{{"md5ext": name}}})
	}
	raw, err := json.Marshal(map[string]any{"targets": targets})
	if err != nil {
		t.Fatal(err)
	}
	up.projectJSON = raw
	return up
}

func (up *parallelUpstream) record(name string) {
	up.mu.Lock()
	up.hits[name]++
	up.mu.Unlock()
}

func (up *parallelUpstream) hit(name string) int {
	up.mu.Lock()
	defer up.mu.Unlock()
	return up.hits[name]
}

func (up *parallelUpstream) handler(t *testing.T) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := bytes.Split([]byte(r.URL.Path), []byte("/"))
		if len(parts) < 3 {
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		endpoint := string(parts[1])
		switch endpoint {
		case "metadata":
			var id int64
			_, _ = fmt.Sscan(path.Base(r.URL.Path), &id)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": id, "public": true, "history": map[string]any{"modified": "2026-01-01T00:00:00Z"},
			})
		case "project":
			up.projectN.Add(1)
			if up.delay > 0 {
				time.Sleep(up.delay)
			}
			_, _ = w.Write(up.projectJSON)
		case "asset", "backup":
			name := string(parts[2])
			n := up.running.Add(1)
			defer up.running.Add(-1)
			for prev := up.peak.Load(); n > prev && !up.peak.CompareAndSwap(prev, n); prev = up.peak.Load() {
			}
			up.record(name)
			if up.delay > 0 {
				time.Sleep(up.delay)
			}
			if up.missing[name] {
				// 403 既不是临时故障也构不成缺件确认，落在 ASSET_UNCONFIRMED。
				w.WriteHeader(http.StatusForbidden)
				return
			}
			_, _ = w.Write(up.data[name])
		case "thumbnail":
			_, _ = w.Write(up.thumbnail)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	})
}

func (up *parallelUpstream) collector(server *httptest.Server, archive *archiveFixture, published *Result) Collector {
	return Collector{
		Scratch: Scratch{Client: server.Client(), Gate: &testGate{}, Attempts: 1, Backoff: time.Millisecond, MaxBytes: 1 << 20,
			MetadataURL: server.URL + "/metadata", ProjectURL: server.URL + "/project", AssetURL: server.URL + "/asset",
			BackupURL: server.URL + "/backup", ThumbnailURL: server.URL + "/thumbnail", ProjectHost: "127.0.0.1",
			Audit: func(context.Context, runmodel.RequestAttempt) error { return nil }},
		Archive: archive, MetadataTTL: time.Minute,
		State: func(context.Context, int64) (ProjectState, error) {
			return ProjectState{RepoID: fmt.Sprintf("scratch-%d", parallelProject)}, nil
		},
		Publish: func(_ context.Context, _ uuid.UUID, _ int64, r Result) error { *published = r; return nil },
	}
}

func TestAssetsRunConcurrentlyAndKeepOrder(t *testing.T) {
	up := newParallelUpstream(t, 8, 15*time.Millisecond)
	server := httptest.NewTLSServer(up.handler(t))
	defer server.Close()
	var result Result
	archive := &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}
	collector := up.collector(server, archive, &result)
	if err := collector.Process(t.Context(), uuid.New(), ProjectTask{ProjectID: parallelProject}); err != nil {
		t.Fatal(err)
	}
	if result.Status != archiveapi.CollectionResultComplete || len(result.Files) != len(up.names)+1 {
		t.Fatalf("status = %s, files = %d", result.Status, len(result.Files))
	}
	sorted := slices.Clone(up.names)
	slices.Sort(sorted)
	paths := make([]string, 0, len(result.Files)-1)
	for _, file := range result.Files[1:] {
		paths = append(paths, file.Path)
	}
	if !slices.Equal(paths, sorted) {
		t.Fatalf("files = %v, want %v", paths, sorted)
	}
	for _, name := range up.names {
		if hits := up.hit(name); hits != 1 {
			t.Fatalf("asset %s requested %d times", name, hits)
		}
	}
	// 四个素材并发是上限；同时观察到两个以上在途，才说明确实并行了。
	if peak := up.peak.Load(); peak < 2 || peak > assetConcurrency {
		t.Fatalf("peak asset concurrency = %d", peak)
	}
}

func TestAssetFailureKeepsProcessingOtherAssets(t *testing.T) {
	up := newParallelUpstream(t, 6, 5*time.Millisecond)
	unconfirmed := up.names[2]
	up.missing[unconfirmed] = true
	server := httptest.NewTLSServer(up.handler(t))
	defer server.Close()
	var result Result
	collector := up.collector(server, &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}, &result)
	if err := collector.Process(t.Context(), uuid.New(), ProjectTask{ProjectID: parallelProject}); err != nil {
		t.Fatal(err)
	}
	// 主源与备用源都确认过缺件，才允许记为 partial；未确认的素材让整个作品失败。
	if result.Status != archiveapi.CollectionResultFailed || result.ErrorCode != "ASSET_UNCONFIRMED" || !result.KeepPendingSource {
		t.Fatalf("result = %+v", result)
	}
	for _, name := range up.names {
		if hits := up.hit(name); hits == 0 {
			t.Fatalf("asset %s was skipped after another asset failed", name)
		}
	}
	if hits := up.hit(unconfirmed); hits != 2 {
		t.Fatalf("unconfirmed asset requests = %d, want primary and backup", hits)
	}
	if peak := up.peak.Load(); peak > assetConcurrency {
		t.Fatalf("peak asset concurrency = %d", peak)
	}
}

func TestProjectBudgetOnlySettlesCurrentProject(t *testing.T) {
	up := newParallelUpstream(t, 2, 0)
	up.delay = 300 * time.Millisecond
	server := httptest.NewTLSServer(up.handler(t))
	defer server.Close()
	var result Result
	collector := up.collector(server, &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}, &result)
	collector.ProjectBudget = 40 * time.Millisecond
	task := ProjectTask{ProjectID: parallelProject, deadline: collector.projectDeadline()}
	err := collector.Process(t.Context(), uuid.New(), task)
	if !errors.Is(err, errProjectBudgetExceeded) {
		t.Fatalf("budget error = %v", err)
	}

	collector.ProjectBudget = 5 * time.Second
	task.deadline = collector.projectDeadline()
	if err := collector.Process(t.Context(), uuid.New(), task); err != nil {
		t.Fatal(err)
	}
	if result.Status != archiveapi.CollectionResultComplete {
		t.Fatalf("status = %s", result.Status)
	}
	if zero := (Collector{}).projectDeadline(); !zero.IsZero() {
		t.Fatalf("default budget deadline = %s", zero)
	}
}
