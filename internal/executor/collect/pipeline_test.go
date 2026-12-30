package collect

import (
	"context"
	"crypto/md5"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
	"github.com/goplus/rescratch/internal/testpostgres"
)

// seedPipelineRound 建立一轮只有前 count 个作品待处理的轮次。
func seedPipelineRound(t *testing.T, db *sql.DB, count int) uuid.UUID {
	t.Helper()
	run := uuid.New()
	if _, err := db.Exec(`INSERT INTO sync.collection_runs(run_id,config_path,status,started_at,configured_project_count,requested_rps,worker_count)
 VALUES($1,'fixture.txt','running',now(),$2,1000,2)`, run, count); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sync.collection_run_results(run_id,project_id,status)
 SELECT $1,id,'pending' FROM generate_series(1,$2) AS project(id)`, run, count); err != nil {
		t.Fatal(err)
	}
	return run
}

// pipelineCollector 只把结算写回数据库，其余端口用测试桩代替。
func pipelineCollector(t *testing.T, db *sql.DB, fixtureServer *httptest.Server, archive Archive) Collector {
	t.Helper()
	modified := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	gate, err := NewRateGate(1000)
	if err != nil {
		t.Fatal(err)
	}
	return Collector{
		Scratch: scratch.New(scratch.Config{
			Client:    fixtureServer.Client(),
			Gate:      gate,
			Attempts:  1,
			MaxBytes:  1 << 20,
			Endpoints: (scratch.Endpoints{}).ForFixture(fixtureServer.URL),
		}, func(context.Context, scratch.RequestAttempt) error { return nil }),
		Archive: archive, MetadataTTL: time.Minute,
		Planner: stateFunc(func(_ context.Context, id int64) (ProjectState, error) {
			return ProjectState{RepoID: fmt.Sprintf("scratch-%d", id), Thumbnail: objectOf([]byte("thumb")), ThumbnailModified: &modified}, nil
		}),
		PhaseSetter: setPhaseFunc(func(ctx context.Context, run uuid.UUID, id int64, phase string) error {
			_, err := db.ExecContext(ctx, `UPDATE sync.collection_run_results
 SET phase=$3,phase_updated_at=now() WHERE run_id=$1 AND project_id=$2 AND status='collecting'`, run, id, phase)
			return err
		}),
		Publisher: publishFunc(func(ctx context.Context, run uuid.UUID, id int64, result Result) error {
			_, err := db.ExecContext(ctx, `UPDATE sync.collection_run_results
 SET status=$3,finished_at=now() WHERE run_id=$1 AND project_id=$2 AND status='collecting'`, run, id, result.Status)
			return err
		}),
	}
}

type unavailableAssetArchive struct {
	Archive
	digest string
	failed chan struct{}
}

func (a unavailableAssetArchive) Check(ctx context.Context, repo, algorithm, digest string) (Object, bool, error) {
	if algorithm == "md5" && digest == a.digest {
		close(a.failed)
		return Object{}, false, &archiveapi.Error{Kind: archiveapi.Transient, Code: "ARCHIVE_HTTP_503"}
	}
	return a.Archive.Check(ctx, repo, algorithm, digest)
}

func TestAssetPauseSurvivesStorageFailureAndRestart(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	run := seedPipelineRound(t, db, 1)
	up := newParallelUpstream(t, 2, 0)
	names := slices.Clone(up.names)
	slices.Sort(names)
	archive := unavailableAssetArchive{
		Archive: &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}},
		digest:  names[0][:32], failed: make(chan struct{}),
	}
	handler := up.handler(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/asset/"+names[1]+"/get/" {
			select {
			case <-archive.failed:
				w.Header().Set("Retry-After", "3600")
				w.WriteHeader(http.StatusTooManyRequests)
			case <-r.Context().Done():
			}
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c := pipelineCollector(t, db, server, archive)
	pg := Postgres{DB: db, RetryBackoff: time.Minute}
	earliest := time.Now().Add(time.Hour)
	err := c.RunRound(ctx, pg, run, 1, 1)
	var pause *scratch.RetryAfterError
	if !errors.As(err, &pause) || pause.ResumeAt.Before(earliest) {
		t.Fatalf("expected one-hour pause, got %v", err)
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT pause_count FROM sync.collection_runs WHERE run_id=$1", run).Scan(&count); err != nil || count != 1 {
		t.Fatalf("persisted pauses = %d, error = %v", count, err)
	}
	restarted := Worker{pg: pg}
	var restored *scratch.RetryAfterError
	err = restarted.Run(ctx, run, 1, 1)
	if !errors.As(err, &restored) || restored.ResumeAt.Sub(pause.ResumeAt).Abs() > time.Microsecond {
		t.Fatalf("restart returned %v, want pause until %s", err, pause.ResumeAt)
	}
}

func TestAbortReleasesWholeClaimedBatch(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	run := seedPipelineRound(t, db, 6)
	fixtureServer := httptest.NewTLSServer(http.NotFoundHandler())
	defer fixtureServer.Close()
	c := pipelineCollector(t, db, fixtureServer, &archiveFixture{})
	c.Checkers = 2
	c.Planner = stateFunc(func(ctx context.Context, _ int64) (ProjectState, error) {
		<-ctx.Done()
		return ProjectState{}, ctx.Err()
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- c.RunRound(ctx, Postgres{DB: db}, run, 1, 1) }()
	// 两个检查都在等待，下一批已领取但还不能交接。
	for {
		var claimed int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM sync.collection_run_results WHERE run_id=$1 AND status='collecting'", run).Scan(&claimed); err != nil {
			t.Fatal(err)
		}
		if claimed == 4 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("round error = %v", err)
	}
	var pending int
	if err := db.QueryRow("SELECT count(*) FROM sync.collection_run_results WHERE run_id=$1 AND status='pending'", run).Scan(&pending); err != nil || pending != 6 {
		t.Fatalf("pending = %d, error = %v", pending, err)
	}
}

// 一个作品的元数据还没返回时，另一个作品已经进入源码下载：检查不按批等待。
func TestMetadataChecksDoNotWaitForBatch(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	p := Postgres{DB: db}
	run := seedPipelineRound(t, db, 2)

	projectTwoStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var twoOnce sync.Once
	fixtureServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metadata/1":
			// 第一个作品的元数据一直挂起，直到第二个作品开始下载源码。
			select {
			case <-projectTwoStarted:
			case <-releaseFirst:
			}
			fmt.Fprint(w, `{"id":1,"public":true,"history":{"modified":"2026-01-01T00:00:00Z"}}`)
		case "/metadata/2":
			fmt.Fprint(w, `{"id":2,"public":true,"history":{"modified":"2026-01-01T00:00:00Z"}}`)
		case "/project/1", "/project/2":
			if r.URL.Path == "/project/2" {
				twoOnce.Do(func() { close(projectTwoStarted) })
			}
			fmt.Fprint(w, `{"targets":[]}`)
		default:
			t.Errorf("unexpected Scratch path %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer fixtureServer.Close()
	defer close(releaseFirst)

	collector := pipelineCollector(t, db, fixtureServer, &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}})
	collector.Checkers = 2
	collector.AssetWorkers = 2
	done := make(chan error, 1)
	go func() { done <- collector.RunRound(t.Context(), p, run, 4, 2) }()
	select {
	case <-projectTwoStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("second project never started while the first metadata response was pending")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{1, 2} {
		var status archiveapi.CollectionResultStatus
		if err := db.QueryRow(`SELECT status FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, run, id).
			Scan(&status); err != nil || status != archiveapi.CollectionResultComplete {
			t.Fatalf("project %d: status = %s, %v", id, status, err)
		}
	}
}

// 素材池全轮共享：并发上限是本轮配置，不是每个作品各算一份。
func TestAssetsShareOneRoundPool(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	p := Postgres{DB: db}
	run := seedPipelineRound(t, db, 2)

	projectJSON := map[string][]byte{}
	type assetFile struct {
		data    []byte
		project int
	}
	assetBytes := map[string]assetFile{}
	for project, count := range []int{1, 2} {
		id := project + 1
		costumes := make([]map[string]string, 0, count)
		for i := range count {
			content := fmt.Appendf(nil, "project-%d-asset-%d", id, i)
			name := fmt.Sprintf("%x.svg", md5.Sum(content))
			assetBytes[name] = assetFile{data: content, project: id}
			costumes = append(costumes, map[string]string{"md5ext": name})
		}
		raw, err := json.Marshal(map[string]any{"targets": []any{map[string]any{"costumes": costumes}}})
		if err != nil {
			t.Fatal(err)
		}
		projectJSON[fmt.Sprintf("/project/%d", id)] = raw
	}

	firstAssetStarted := make(chan struct{})
	signalFirstAsset := sync.OnceFunc(func() { close(firstAssetStarted) })
	assetRequests := make(chan int, len(assetBytes))
	releaseAssets := make(chan struct{})
	fixtureServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/metadata/"):
			fmt.Fprintf(w, `{"id":%s,"public":true,"history":{"modified":"2026-01-01T00:00:00Z"}}`, r.URL.Path[len("/metadata/"):])
		case projectJSON[r.URL.Path] != nil:
			if r.URL.Path == "/project/2" {
				select {
				case <-firstAssetStarted:
				case <-r.Context().Done():
					return
				}
			}
			_, _ = w.Write(projectJSON[r.URL.Path])
		default:
			segments := strings.Split(r.URL.Path, "/")
			if len(segments) < 3 {
				t.Errorf("unexpected Scratch path %s", r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			asset, ok := assetBytes[segments[2]]
			if !ok {
				t.Errorf("unexpected Scratch path %s", r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			select {
			case assetRequests <- asset.project:
			case <-r.Context().Done():
				return
			}
			if asset.project == 1 {
				signalFirstAsset()
			}
			select {
			case <-releaseAssets:
				_, _ = w.Write(asset.data)
			case <-r.Context().Done():
			}
		}
	}))
	defer fixtureServer.Close()

	collector := pipelineCollector(t, db, fixtureServer, &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}})
	collector.Checkers = 2
	collector.AssetWorkers = 2
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	done := make(chan struct{})
	var roundErr error
	go func() {
		defer close(done)
		roundErr = collector.RunRound(ctx, p, run, 4, 2)
	}()
	defer func() {
		cancel()
		<-done
	}()

	for _, want := range []int{1, 2} {
		select {
		case got := <-assetRequests:
			if got != want {
				t.Fatalf("asset request from project %d, want project %d", got, want)
			}
		case <-done:
			t.Fatalf("round finished before project %d started an asset: %v", want, roundErr)
		case <-ctx.Done():
			t.Fatalf("project %d never started an asset: %v", want, ctx.Err())
		}
	}
	select {
	case project := <-assetRequests:
		t.Fatalf("project %d started a third request while both asset workers were busy", project)
	case <-time.After(200 * time.Millisecond):
	}
	close(releaseAssets)
	<-done
	if roundErr != nil {
		t.Fatal(roundErr)
	}
	for _, id := range []int64{1, 2} {
		var status archiveapi.CollectionResultStatus
		var files int
		if err := db.QueryRow(`SELECT status,missing_asset_count FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, run, id).
			Scan(&status, &files); err != nil || status != archiveapi.CollectionResultComplete || files != 0 {
			t.Fatalf("project %d: status = %s missing = %d, %v", id, status, files, err)
		}
	}
}
