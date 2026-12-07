package collection

import (
	"bytes"
	"context"
	"crypto/md5"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/archiveerr"
	"github.com/goplus/rescratch/api/catalog"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/goplus/rescratch/model"
)

const workerProject int64 = 382035329

func newTestWorker(db *sql.DB, scratch Scratch, archive Archive, remote Catalog) *Worker {
	return NewWorker(db, scratch, archive, remote, time.Hour)
}

func expireTaskRetry(t *testing.T, db *sql.DB, run uuid.UUID) {
	t.Helper()
	if _, err := db.Exec("UPDATE sync.collection_run_results SET retry_after=now() WHERE run_id=$1 AND retry_after IS NOT NULL", run); err != nil {
		t.Fatal(err)
	}
}

type workerCatalog struct {
	state      catalog.State
	stateErr   error
	stateCalls int
	publish    func(int64, string, json.RawMessage) (catalog.Receipt, error)
}

func (c *workerCatalog) State(_ context.Context, project int64) (catalog.State, error) {
	c.stateCalls++
	if project != workerProject {
		return catalog.State{}, fmt.Errorf("unexpected project %d", project)
	}
	return c.state, c.stateErr
}

func (c *workerCatalog) Publish(_ context.Context, project int64, key string, body json.RawMessage) (catalog.Receipt, error) {
	return c.publish(project, key, body)
}

type workerMetadataTransport struct{}

func (workerMetadataTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Path != "/meta/382035329" {
		return nil, fmt.Errorf("unexpected Scratch request %s", req.URL.Path)
	}
	const metadata = `{"id":382035329,"public":true,"history":{"modified":"2026-01-02T00:00:00Z"}}`
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(metadata))}, nil
}

// Only the Sync ledger is real. Neither Scratch nor Git Server listens on a socket.
func workerWithPorts(t *testing.T) (*sql.DB, uuid.UUID, Scratch, *archiveFixture, *workerCatalog) {
	t.Helper()
	db := testpostgres.New(t, "../../../migrations")
	run := uuid.New()
	_, err := db.ExecContext(t.Context(), `INSERT INTO sync.collection_runs(run_id,config_path,configured_project_count,status,started_at,requested_rps,worker_count)
		VALUES($1,'test',1,'running',now(),1,1)`, run)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(t.Context(), `INSERT INTO sync.collection_run_results(run_id,project_id,status) VALUES($1,$2,'pending')`, run, workerProject)
	if err != nil {
		t.Fatal(err)
	}
	scratch := Scratch{Client: &http.Client{Transport: workerMetadataTransport{}}, Gate: &testGate{}, Attempts: 1, MaxBytes: 1024, MetadataURL: "https://scratch.invalid/meta"}
	source := []byte(`{"targets":[]}`)
	sourceObject := objectOf(source)
	thumb := []byte("existing thumbnail")
	thumbObject := objectOf(thumb)
	file := model.RepositoryFile{Path: "project.json", SHA256: sourceObject.SHA256, Size: sourceObject.Size}
	modified := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	state := catalog.State{
		ProjectID: workerProject, Exists: true, RepoID: "existing-repo", ThumbnailModified: &modified,
		Thumbnail: &catalog.Object{SHA256: thumbObject.SHA256, Size: thumbObject.Size},
		Current: &catalog.Version{CommitID: "existing-commit", Modified: &modified, Complete: true,
			Source: catalog.Source{RepositoryFile: file, Format: model.ProjectFormatScratch3JSON}, Files: []model.RepositoryFile{file}},
	}
	archive := &archiveFixture{sha: map[string][]byte{file.SHA256: source, thumbObject.SHA256: thumb}}
	return db, run, scratch, archive, &workerCatalog{state: state}
}

func TestWorkerWithInjectedServicesReplaysLostReceipt(t *testing.T) {
	db, run, scratch, archive, remote := workerWithPorts(t)
	var accepted catalog.Receipt
	var request json.RawMessage
	var calls int
	lost := &archiveerr.Error{Kind: archiveerr.Transient, Code: "RESPONSE_LOST"}
	remote.publish = func(id int64, key string, body json.RawMessage) (catalog.Receipt, error) {
		calls++
		if calls > 1 {
			if key != accepted.PublicationID || id != accepted.ProjectID || !bytes.Equal(request, body) {
				return catalog.Receipt{}, errors.New("replayed publication changed")
			}
			return accepted, nil
		}
		var p catalog.Publication
		if err := json.Unmarshal(body, &p); err != nil {
			return catalog.Receipt{}, err
		}
		if id != workerProject || key == "" || p.Status != model.CollectionResultComplete ||
			p.Snapshot == nil || p.Snapshot.Kind != "reuse" || p.Snapshot.CommitID != remote.state.Current.CommitID ||
			p.RawMetadata == nil || p.RawMetadata.Size == 0 || objectOf(archive.sha[p.RawMetadata.SHA256]) != Object(*p.RawMetadata) {
			return catalog.Receipt{}, fmt.Errorf("unexpected publication for project %d: %s", id, body)
		}
		request = bytes.Clone(body)
		version := p.Source.SHA256
		observation := int64(1)
		accepted = catalog.Receipt{ProjectID: id, PublicationID: key, PublishedAt: p.ObservedAt, Status: p.Status,
			RepoID: p.RepoID, CommitID: &p.Snapshot.CommitID, VersionID: &version, ObservationID: &observation,
			SourceModifiedAt: remote.state.Current.Modified, SourceObservedAt: &p.ObservedAt}
		return catalog.Receipt{}, lost
	}
	execute := func() error { return newTestWorker(db, scratch, archive, remote).Run(t.Context(), run, 1, 1) }
	if err := execute(); err == nil {
		t.Fatal("first run settled a round that still has an unfinished task")
	}
	var status string
	var plan, hasReceipt, watermark bool
	readProgress := func() {
		t.Helper()
		err := db.QueryRowContext(t.Context(), `SELECT status,receipt_json IS NOT NULL,
			EXISTS(SELECT 1 FROM sync.sync_commit_plans WHERE run_id=r.run_id AND project_id=r.project_id),
			EXISTS(SELECT 1 FROM sync.crawl_state WHERE project_id=r.project_id)
			FROM sync.collection_run_results r WHERE run_id=$1 AND project_id=$2`, run, workerProject).Scan(&status, &hasReceipt, &plan, &watermark)
		if err != nil {
			t.Fatal(err)
		}
	}
	readProgress()
	if status != "pending" || !plan || hasReceipt || watermark {
		t.Fatalf("before retry: status=%s plan=%v receipt=%v watermark=%v", status, plan, hasReceipt, watermark)
	}
	if _, err := db.Exec("UPDATE sync.collection_run_results SET retry_after=now()+interval '1 hour' WHERE run_id=$1", run); err != nil {
		t.Fatal(err)
	}
	if err := execute(); err == nil || calls != 1 {
		t.Fatalf("premature replay: calls=%d err=%v", calls, err)
	}
	before := readStages(t, db, run, workerProject)
	if before.delta["checking"].Samples != 1 || before.delta["uploading"].Samples != 0 || before.delta["publishing"].Samples != 1 || before.delta["settle"].Samples != 1 {
		t.Fatalf("before replay: %v", before.delta)
	}
	if _, err := db.Exec("UPDATE sync.collection_run_results SET retry_since=now()-interval '8 seconds',retry_after=now()-interval '3 seconds' WHERE run_id=$1", run); err != nil {
		t.Fatal(err)
	}
	if err := execute(); err != nil {
		t.Fatal(err)
	}
	readProgress()
	if status != "complete" || plan || !hasReceipt || !watermark || remote.stateCalls != 1 || calls != 2 {
		t.Fatalf("after retry: status=%s plan=%v receipt=%v watermark=%v state calls=%d publish calls=%d", status, plan, hasReceipt, watermark, remote.stateCalls, calls)
	}
	after := readStages(t, db, run, workerProject)
	testSample(t, after, "waitRetry", 1, 5000, 5000)
	if after.delta["publishing"].Samples != 2 || after.delta["settle"].Samples != 2 || after.delta["checking"] != before.delta["checking"] || after.delta["uploading"] != before.delta["uploading"] {
		t.Fatalf("after replay: %v", after.delta)
	}
	var key, commit string
	err := db.QueryRowContext(t.Context(), `SELECT receipt_json->>'publicationId',commit_id FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, run, workerProject).Scan(&key, &commit)
	if err != nil || key != accepted.PublicationID || commit != *accepted.CommitID {
		t.Fatalf("settled receipt: key=%s commit=%s err=%v", key, commit, err)
	}
}

func TestWorkerSettlesUnconfirmedAssetAfterKnownMissingAsset(t *testing.T) {
	db, run, scratch, archive, remote := workerWithPorts(t)
	remote.publish = func(id int64, key string, body json.RawMessage) (catalog.Receipt, error) {
		var p catalog.Publication
		if err := json.Unmarshal(body, &p); err != nil {
			return catalog.Receipt{}, err
		}
		if p.Source != nil || len(p.Assets) != 0 || p.Result != "error" {
			t.Fatalf("unexpected error observation request: %s", body)
		}
		return catalog.Receipt{ProjectID: id, PublicationID: key, RepoID: p.RepoID, Status: p.Status,
			ObservationID: new(int64(7)), PublishedAt: p.ObservedAt, MissingAssets: []model.MissingAsset{}}, nil
	}
	source := remote.state.Current.Source
	missing := model.MissingAsset{MD5Ext: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.svg", Reason: model.MissingAssetReasonMissing}
	result := Result{
		RepoID:            remote.state.RepoID,
		Status:            model.CollectionResultFailed,
		ErrorCode:         "ASSET_UNCONFIRMED",
		ObservedAt:        time.Now().UTC(),
		Modified:          remote.state.Current.Modified,
		Source:            File{Path: source.Path, Object: Object{SHA256: source.SHA256, Size: source.Size}},
		Missing:           []model.MissingAsset{missing},
		KeepPendingSource: true,
	}
	worker := newTestWorker(db, scratch, archive, remote)
	if err := worker.publish(t.Context(), run, workerProject, result); err != nil {
		t.Fatal(err)
	}
	var status, code, localMissing, pendingSource string
	var receiptMissingCount int
	var hasPlan bool
	err := db.QueryRowContext(t.Context(), `SELECT r.status, r.error_code, r.missing_assets->0->>'md5ext',
		jsonb_array_length(r.receipt_json->'missingAssets'), p.source_sha256,
		EXISTS(SELECT 1 FROM sync.sync_commit_plans WHERE run_id=r.run_id AND project_id=r.project_id)
		FROM sync.collection_run_results r JOIN sync.pending_source_retries p USING (project_id)
		WHERE r.run_id=$1 AND r.project_id=$2`, run, workerProject).
		Scan(&status, &code, &localMissing, &receiptMissingCount, &pendingSource, &hasPlan)
	if err != nil {
		t.Fatal(err)
	}
	if status != "failed" || code != result.ErrorCode || localMissing != missing.MD5Ext ||
		receiptMissingCount != 0 || pendingSource != source.SHA256 || hasPlan {
		t.Fatalf("status=%s code=%s local missing=%s receipt missing=%d pending source=%s has plan=%v",
			status, code, localMissing, receiptMissingCount, pendingSource, hasPlan)
	}
}

func TestWorkerReusesSourceAfterTransientAssetFailure(t *testing.T) {
	db, run, scratch, archive, remote := workerWithPorts(t)
	archive.md5 = make(map[string]Object)
	remote.state.Current = nil
	asset := []byte("fixture asset")
	name := fmt.Sprintf("%x.svg", md5.Sum(asset))
	source := fmt.Appendf(nil, `{"targets":[{"costumes":[{"md5ext":%q}]}]}`, name)
	digest := objectOf(source).SHA256
	var sourceRequests atomic.Int32
	var assetAvailable atomic.Bool
	scratch.ProjectURL = "https://scratch.invalid/project"
	scratch.ProjectHost = "scratch.invalid"
	scratch.AssetURL = "https://scratch.invalid/asset"
	scratch.BackupURL = "https://scratch.invalid/backup"
	scratch.Client.Transport = stageTransport(func(req *http.Request) (*http.Response, error) {
		status := http.StatusOK
		var body []byte
		switch req.URL.Path {
		case fmt.Sprintf("/project/%d", workerProject):
			sourceRequests.Add(1)
			body = source
		case "/asset/" + name + "/get/", "/backup/" + name + "/get/":
			if assetAvailable.Load() {
				body = asset
			} else {
				status = http.StatusServiceUnavailable
			}
		default:
			return workerMetadataTransport{}.RoundTrip(req)
		}
		return &http.Response{StatusCode: status, Body: io.NopCloser(bytes.NewReader(body))}, nil
	})
	remote.publish = func(id int64, key string, body json.RawMessage) (catalog.Receipt, error) {
		var p catalog.Publication
		if err := json.Unmarshal(body, &p); err != nil {
			return catalog.Receipt{}, err
		}
		if !assetAvailable.Load() || p.Status != model.CollectionResultComplete || p.Source == nil || p.Source.SHA256 != digest {
			t.Errorf("unexpected publication: status=%s, source=%v", p.Status, p.Source)
		}
		return catalog.Receipt{
			ProjectID: id, PublicationID: key, RepoID: p.RepoID, Status: p.Status,
			ObservationID: new(int64(1)), VersionID: &digest, CommitID: new("fixture-commit"),
			PublishedAt: p.ObservedAt, SourceModifiedAt: remote.state.ThumbnailModified, SourceObservedAt: &p.ObservedAt,
		}, nil
	}

	for attempt := 1; attempt <= maxTaskAttempts; attempt++ {
		err := newTestWorker(db, scratch, archive, remote).Run(t.Context(), run, 1, 1)
		wantStatus, wantCode := "pending", ""
		if attempt == maxTaskAttempts {
			wantStatus, wantCode = "failed", "UPSTREAM_HTTP_503"
		}
		if (err == nil) != (wantStatus == "failed") {
			t.Fatalf("attempt %d: worker returned %v", attempt, err)
		}
		var status, code, pending string
		if err := db.QueryRow(`SELECT r.status,coalesce(r.error_code,''),coalesce(p.source_sha256,'')
 FROM sync.collection_run_results r LEFT JOIN sync.pending_source_retries p USING (project_id)
 WHERE r.run_id=$1 AND r.project_id=$2`, run, workerProject).Scan(&status, &code, &pending); err != nil {
			t.Fatal(err)
		}
		if status != wantStatus || code != wantCode || pending != digest {
			t.Errorf("attempt %d: status=%s code=%q pending source=%q", attempt, status, code, pending)
		}
		expireTaskRetry(t, db, run)
	}
	if got := sourceRequests.Load(); got != 1 {
		t.Errorf("Scratch source requests after three attempts = %d, want 1", got)
	}

	nextRun := seedPipelineRound(t, db, 1)
	if _, err := db.Exec(`UPDATE sync.collection_run_results SET project_id=$2 WHERE run_id=$1`, nextRun, workerProject); err != nil {
		t.Fatal(err)
	}
	assetAvailable.Store(true)
	if err := newTestWorker(db, scratch, archive, remote).Run(t.Context(), nextRun, 1, 1); err != nil {
		t.Fatal(err)
	}
	var status string
	var hasPending bool
	if err := db.QueryRow(`SELECT status, EXISTS(SELECT 1 FROM sync.pending_source_retries WHERE project_id=$2)
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, nextRun, workerProject).Scan(&status, &hasPending); err != nil {
		t.Fatal(err)
	}
	if status != "complete" || hasPending || sourceRequests.Load() != 1 {
		t.Fatalf("recovery: status=%s pending source=%v Scratch source requests=%d", status, hasPending, sourceRequests.Load())
	}
}

type archiveReadCounter struct {
	Archive
	reads int
}

func (a *archiveReadCounter) Read(ctx context.Context, repo, sha string) ([]byte, bool, error) {
	a.reads++
	return a.Archive.Read(ctx, repo, sha)
}

func TestWorkerKeepsVerifiedSourceOnTransientAssetFailure(t *testing.T) {
	db, run, scratch, archive, remote := workerWithPorts(t)
	const asset = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.svg"
	source := fmt.Appendf(nil, `{"targets":[{"costumes":[{"md5ext":%q}]}]}`, asset)
	object := objectOf(source)
	archive.sha[object.SHA256] = source
	file := model.RepositoryFile{Path: "project.json", SHA256: object.SHA256, Size: object.Size}
	remote.state.Current.Source.RepositoryFile = file
	remote.state.Current.Files = []model.RepositoryFile{file}
	remote.state.Current.Assets = []catalog.Asset{{MD5Ext: asset}}
	scratch.AssetURL = "https://scratch.invalid/asset"
	scratch.BackupURL = "https://scratch.invalid/backup"
	scratch.Client.Transport = stageTransport(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/asset/" + asset + "/get/", "/backup/" + asset + "/get/":
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody}, nil
		default:
			return workerMetadataTransport{}.RoundTrip(req)
		}
	})
	trackedArchive := &archiveReadCounter{Archive: archive}
	worker := newTestWorker(db, scratch, trackedArchive, remote)
	for range 2 {
		if err := worker.Run(t.Context(), run, 1, 1); err == nil {
			t.Fatal("worker finished despite retryable asset failure")
		}
		expireTaskRetry(t, db, run)
	}
	var status string
	var attempts, assetFailures int
	var hasPending bool
	if err := db.QueryRowContext(t.Context(), `SELECT r.status, r.attempt_count,
 EXISTS(SELECT 1 FROM sync.pending_source_retries WHERE project_id=r.project_id),
 (SELECT count(*) FROM sync.request_attempts WHERE run_id=r.run_id AND project_id=r.project_id AND http_status=503)
 FROM sync.collection_run_results r WHERE run_id=$1 AND project_id=$2`, run, workerProject).
		Scan(&status, &attempts, &hasPending, &assetFailures); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || attempts != 2 || assetFailures != 4 || hasPending || trackedArchive.reads != 0 {
		t.Fatalf("status=%s attempts=%d asset failures=%d pending source=%t archive reads=%d", status, attempts, assetFailures, hasPending, trackedArchive.reads)
	}
}

func TestWorkerClearsOnlyMatchingPendingSource(t *testing.T) {
	for _, tc := range []struct {
		name     string
		change   func(*model.PendingSourceRetry)
		wantKeep bool
	}{
		{name: "matching nullable modified"},
		{"different archive", func(p *model.PendingSourceRetry) { p.RepoID = "other-repo" }, true},
		{"different digest", func(p *model.PendingSourceRetry) { p.SourceSHA256 = objectOf([]byte("other source")).SHA256 }, true},
		{"different modified", func(p *model.PendingSourceRetry) { p.Modified = &p.ObservedAt }, true},
		{"newer observation", func(p *model.PendingSourceRetry) { p.ObservedAt = p.ObservedAt.Add(2 * time.Second) }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, run, scratch, archive, remote := workerWithPorts(t)
			ctx := t.Context()
			observedAt := time.Now().UTC()
			file := remote.state.Current.Source
			pending := model.PendingSourceRetry{
				ProjectID: workerProject, RepoID: remote.state.RepoID, SourceSHA256: file.SHA256,
				ObservedAt: observedAt.Add(-time.Second),
			}
			if tc.change != nil {
				tc.change(&pending)
			}
			if _, err := db.ExecContext(ctx, `INSERT INTO sync.pending_source_retries(project_id,repo_id,source_sha256,observed_at,modified)
 VALUES($1,$2,$3,$4,$5)`, pending.ProjectID, pending.RepoID, pending.SourceSHA256, pending.ObservedAt, pending.Modified); err != nil {
				t.Fatal(err)
			}
			remote.publish = func(id int64, key string, _ json.RawMessage) (catalog.Receipt, error) {
				return catalog.Receipt{ProjectID: id, PublicationID: key, RepoID: remote.state.RepoID, Status: model.CollectionResultComplete,
					ObservationID: new(int64(1)), VersionID: &file.SHA256, CommitID: &remote.state.Current.CommitID, PublishedAt: observedAt}, nil
			}
			result := Result{RepoID: remote.state.RepoID, Status: model.CollectionResultComplete, ObservedAt: observedAt,
				Source: File{Path: file.Path, Object: Object{SHA256: file.SHA256, Size: file.Size}}, Format: file.Format,
				ReuseSnapshot: true, CommitID: remote.state.Current.CommitID}
			if err := newTestWorker(db, scratch, archive, remote).publish(ctx, run, workerProject, result); err != nil {
				t.Fatal(err)
			}
			var status model.CollectionResultStatus
			var kept bool
			if err := db.QueryRowContext(ctx, `SELECT status, EXISTS(SELECT 1 FROM sync.pending_source_retries WHERE project_id=$2)
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, run, workerProject).Scan(&status, &kept); err != nil {
				t.Fatal(err)
			}
			if status != model.CollectionResultComplete || kept != tc.wantKeep {
				t.Fatalf("status=%s kept pending source=%t, want complete and %t", status, kept, tc.wantKeep)
			}
		})
	}
}

func TestWorkerWithInjectedServicesSettlesRejections(t *testing.T) {
	for _, tc := range []struct {
		name    string
		atState bool
		err     *archiveerr.Error
	}{
		{"state permission", true, &archiveerr.Error{Kind: archiveerr.Permission, Code: "PERMISSION_DENIED"}},
		{"publication permission", false, &archiveerr.Error{Kind: archiveerr.Permission, Code: "PERMISSION_DENIED"}},
		{"publication conflict", false, &archiveerr.Error{Kind: archiveerr.Conflict, Code: "REF_CONFLICT"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, run, scratch, archive, remote := workerWithPorts(t)
			if tc.atState {
				remote.stateErr = tc.err
			}
			calls := 0
			remote.publish = func(int64, string, json.RawMessage) (catalog.Receipt, error) {
				calls++
				return catalog.Receipt{}, tc.err
			}
			if err := newTestWorker(db, scratch, archive, remote).Run(t.Context(), run, 1, 1); err != nil {
				t.Fatal(err)
			}
			var status, code string
			var plan, hasReceipt, watermark bool
			err := db.QueryRowContext(t.Context(), `SELECT status,error_code,receipt_json IS NOT NULL,
				EXISTS(SELECT 1 FROM sync.sync_commit_plans WHERE run_id=r.run_id AND project_id=r.project_id),
				EXISTS(SELECT 1 FROM sync.crawl_state WHERE project_id=r.project_id)
				FROM sync.collection_run_results r WHERE run_id=$1 AND project_id=$2`, run, workerProject).Scan(&status, &code, &hasReceipt, &plan, &watermark)
			if err != nil {
				t.Fatal(err)
			}
			wantCalls := 1
			if tc.atState {
				wantCalls = 0
			}
			if status != "failed" || code != tc.err.Code || plan != !tc.atState || hasReceipt || watermark || calls != wantCalls {
				t.Fatalf("status=%s code=%s plan=%v receipt=%v watermark=%v publish calls=%d", status, code, plan, hasReceipt, watermark, calls)
			}
		})
	}
}

func TestWorkerRetriesCatalogAuthentication(t *testing.T) {
	for _, tc := range []struct {
		name              string
		atState, recovers bool
	}{
		{"publication recovers after restart", false, true},
		{"publication retry limit survives restart", false, false},
		{"state retries are bounded", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, run, scratch, archive, remote := workerWithPorts(t)
			cause := &archiveerr.Error{Kind: archiveerr.Authentication, Code: "UNAUTHENTICATED"}
			if tc.atState {
				remote.stateErr = cause
			}
			var planned json.RawMessage
			var publicationID string
			calls := 0
			remote.publish = func(id int64, key string, body json.RawMessage) (catalog.Receipt, error) {
				calls++
				if calls == 1 {
					planned, publicationID = bytes.Clone(body), key
				}
				if key != publicationID || !bytes.Equal(planned, body) {
					return catalog.Receipt{}, errors.New("authentication retry changed the fixed publication")
				}
				if !tc.recovers || calls == 1 {
					return catalog.Receipt{}, cause
				}
				var p catalog.Publication
				if err := json.Unmarshal(body, &p); err != nil {
					return catalog.Receipt{}, err
				}
				version := p.Source.SHA256
				observation := int64(1)
				return catalog.Receipt{ProjectID: id, PublicationID: key, RepoID: p.RepoID, Status: p.Status, PublishedAt: p.ObservedAt,
					CommitID: &p.Snapshot.CommitID, VersionID: &version, ObservationID: &observation,
					SourceModifiedAt: remote.state.Current.Modified, SourceObservedAt: &p.ObservedAt}, nil
			}

			last := maxAuthenticationAttempts
			if tc.recovers {
				last = 2
			}
			for attempt := 1; attempt <= last; attempt++ {
				if attempt > 1 {
					expireTaskRetry(t, db, run)
				}
				err := newTestWorker(db, scratch, archive, remote).Run(t.Context(), run, 1, 1)
				if (attempt == last) != (err == nil) {
					t.Fatalf("attempt %d: %v", attempt, err)
				}
				var status, code string
				var receipt, watermark bool
				err = db.QueryRow(`SELECT status,coalesce(error_code,''),receipt_json IS NOT NULL,
 EXISTS(SELECT 1 FROM sync.crawl_state WHERE project_id=$2)
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, run, workerProject).Scan(&status, &code, &receipt, &watermark)
				wantStatus, wantCode := "pending", ""
				if attempt == last {
					if tc.recovers {
						wantStatus = "complete"
					} else {
						wantStatus, wantCode = "failed", "UNAUTHENTICATED"
					}
				}
				settled := attempt == last && tc.recovers
				if err != nil || status != wantStatus || code != wantCode || receipt != settled || watermark != settled {
					t.Fatalf("attempt %d: status=%s code=%s receipt=%v watermark=%v (%v)", attempt, status, code, receipt, watermark, err)
				}
			}
			if tc.atState && calls != 0 || !tc.atState && calls != last {
				t.Fatalf("publish calls = %d for %d attempts", calls, last)
			}
		})
	}
}

type repairArchive struct {
	Archive
	storage HTTPArchive
}

func (a repairArchive) Check(ctx context.Context, repo, algorithm, digest string) (Object, bool, error) {
	if repo == "scratch-1" {
		return a.storage.Check(ctx, repo, algorithm, digest)
	}
	return a.Archive.Check(ctx, repo, algorithm, digest)
}

func (a repairArchive) Put(ctx context.Context, repo string, obj Object, md5 string, data []byte) error {
	if repo == "scratch-1" {
		return a.storage.Put(ctx, repo, obj, md5, data)
	}
	return a.Archive.Put(ctx, repo, obj, md5, data)
}

func TestWorkerIsolatesRejectedPlan(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		wantCode string
		attempts int
	}{
		{"unprocessable publication", &catalog.ResponseError{Status: http.StatusUnprocessableEntity}, "ARCHIVE_HTTP_422", 1},
		{"receipt for another project", nil, "PUBLICATION_RECEIPT_MISMATCH", 1},
		{"repair authentication", &archiveerr.Error{Kind: archiveerr.Conflict, Code: "OBJECT_REQUIRED", RepairObjects: true}, "UNAUTHENTICATED", 3},
		{"repair upload rejected", &archiveerr.Error{Kind: archiveerr.Conflict, Code: "OBJECT_REQUIRED", RepairObjects: true}, "OBJECT_HASH_MISMATCH", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, run, scratch, archive, remote := workerWithPorts(t)
			raw, err := json.Marshal(metadataSnapshot{Metadata: catalog.Metadata{ID: 1, Public: new(true)}})
			if err != nil {
				t.Fatal(err)
			}
			obj := objectOf(raw)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case tc.wantCode == "UNAUTHENTICATED":
					w.WriteHeader(http.StatusUnauthorized)
				case r.Method == http.MethodPost:
					fmt.Fprintf(w, `{"missing":[{"algorithm":"sha256","digest":%q}]}`, obj.SHA256)
				case r.Method == http.MethodPut:
					w.WriteHeader(http.StatusBadRequest)
					io.WriteString(w, `{"code":"OBJECT_HASH_MISMATCH"}`)
				default:
					t.Errorf("unexpected repair request %s %s", r.Method, r.URL.Path)
				}
			}))
			defer server.Close()
			storage := repairArchive{archive, HTTPArchive{Client: server.Client(), BaseURL: server.URL, Token: "test"}}
			if _, err := db.Exec(`INSERT INTO sync.collection_run_results(run_id,project_id,status)
 VALUES($1,1,'collecting')`, run); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Exec(`INSERT INTO sync.sync_commit_plans(run_id,project_id,repo_id,operation_id,publication_id,request,publication)
 VALUES($1,1,'scratch-1','fixed','fixed',$2,'{}')`, run, fmt.Sprintf(`{"repoId":"scratch-1","observedAt":"2026-01-01T00:00:00Z","result":"error","collectionStatus":"failed","metadata":{"id":1,"public":true},"metrics":{},"rawMetadata":{"sha256":%q,"size":%d}}`, obj.SHA256, obj.Size)); err != nil {
				t.Fatal(err)
			}
			remote.publish = func(id int64, key string, body json.RawMessage) (catalog.Receipt, error) {
				if id == 1 {
					return catalog.Receipt{ProjectID: workerProject, PublicationID: key, RepoID: "scratch-1", Status: "failed"}, tc.err
				}
				var p catalog.Publication
				if err := json.Unmarshal(body, &p); err != nil {
					return catalog.Receipt{}, err
				}
				return catalog.Receipt{ProjectID: id, PublicationID: key, RepoID: p.RepoID, Status: p.Status,
					ObservationID: new(int64(7)), VersionID: &p.Source.SHA256, CommitID: &p.Snapshot.CommitID}, nil
			}
			for attempt := 1; attempt <= tc.attempts; attempt++ {
				err := newTestWorker(db, scratch, storage, remote).Run(t.Context(), run, 1, 1)
				if (err == nil) != (attempt == tc.attempts) {
					t.Fatalf("attempt %d: %v", attempt, err)
				}
				var otherStatus string
				if err := db.QueryRow("SELECT status FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2", run, workerProject).Scan(&otherStatus); err != nil || otherStatus != "complete" {
					t.Fatalf("other project: status=%s err=%v", otherStatus, err)
				}
				expireTaskRetry(t, db, run)
			}
			var status, code string
			var attempts int
			if err := db.QueryRow(`SELECT status,error_code,attempt_count FROM sync.collection_run_results WHERE run_id=$1 AND project_id=1`, run).Scan(&status, &code, &attempts); err != nil {
				t.Fatal(err)
			}
			if status != "failed" || code != tc.wantCode || attempts != tc.attempts {
				t.Fatalf("rejected plan: status=%s code=%s attempts=%d", status, code, attempts)
			}
			if err := db.QueryRow("SELECT status FROM sync.collection_runs WHERE run_id=$1", run).Scan(&status); err != nil || status != "succeeded" {
				t.Fatalf("round status=%s err=%v", status, err)
			}
		})
	}
}
