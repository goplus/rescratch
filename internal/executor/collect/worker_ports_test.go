package collect

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/executor/plan"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
	"github.com/goplus/rescratch/internal/testpostgres"
)

const workerProject int64 = 382035329

func newTestWorker(db *sql.DB, scratchConfig scratch.Config, archive Archive, remote Catalog) *Worker {
	return NewWorker(db, scratchConfig, archive, remote, time.Hour)
}

func expireTaskRetry(t *testing.T, db *sql.DB, run uuid.UUID) {
	t.Helper()
	if _, err := db.Exec("UPDATE sync.collection_run_results SET retry_after=now() WHERE run_id=$1 AND retry_after IS NOT NULL", run); err != nil {
		t.Fatal(err)
	}
}

type workerCatalog struct {
	state      archiveapi.State
	stateErr   error
	stateCalls int
	publish    func(int64, string, json.RawMessage) (archiveapi.Receipt, error)
}

func (c *workerCatalog) RepoID(ctx context.Context, project int64) (string, error) {
	state, err := c.State(ctx, project)
	return state.RepoID, err
}

func (c *workerCatalog) State(_ context.Context, project int64) (archiveapi.State, error) {
	c.stateCalls++
	if project != workerProject {
		return archiveapi.State{}, fmt.Errorf("unexpected project %d", project)
	}
	return c.state, c.stateErr
}

func (c *workerCatalog) Publish(_ context.Context, project int64, key string, body json.RawMessage) (archiveapi.Receipt, error) {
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
func workerWithPorts(t *testing.T) (*sql.DB, uuid.UUID, scratch.Config, *archiveFixture, *workerCatalog) {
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
	scratchConfig := scratch.Config{Client: &http.Client{Transport: workerMetadataTransport{}}, Gate: &testGate{}, Attempts: 1, MaxBytes: 1024, Endpoints: scratch.Endpoints{Metadata: "https://scratch.invalid/meta"}}
	source := []byte(`{"targets":[]}`)
	sourceObject := objectOf(source)
	thumb := []byte("existing thumbnail")
	thumbObject := objectOf(thumb)
	file := archiveapi.RepositoryFile{Path: "project.json", SHA256: sourceObject.SHA256, Size: sourceObject.Size}
	modified := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	state := archiveapi.State{
		ProjectID: workerProject, Exists: true, RepoID: "existing-repo", ThumbnailModified: &modified,
		Thumbnail: &archiveapi.Object{SHA256: thumbObject.SHA256, Size: thumbObject.Size},
		Current: &archiveapi.Version{CommitID: "existing-commit", Modified: &modified, Complete: true,
			Source: archiveapi.Source{RepositoryFile: file, Format: archivebase.ProjectFormatScratch3JSON}, Files: []archiveapi.RepositoryFile{file}},
	}
	archive := &archiveFixture{sha: map[string][]byte{file.SHA256: source, thumbObject.SHA256: thumb}}
	return db, run, scratchConfig, archive, &workerCatalog{state: state}
}

func TestWorkerPersistsQueuedPlanReason(t *testing.T) {
	for _, reason := range []plan.Reason{plan.ReasonModified, plan.ReasonPendingRetry, plan.ReasonThumbnailMissing, plan.ReasonAssetGap} {
		t.Run(string(reason), func(t *testing.T) {
			db, run, scratch, archive, remote := workerWithPorts(t)
			server := httptest.NewTLSServer(newParallelUpstream(t, 0, 0).handler(t))
			defer server.Close()
			scratch.Client = server.Client()
			scratch.Endpoints = scratch.Endpoints.ForFixture(server.URL)
			modified := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			remote.state.Current.Modified = &modified
			remote.state.ThumbnailModified = &modified
			switch reason {
			case plan.ReasonModified:
				remote.state.Current.Modified = nil
			case plan.ReasonPendingRetry:
				_, err := db.Exec(`INSERT INTO sync.pending_source_retries(project_id,repo_id,source_sha256,observed_at,modified) VALUES($1,$2,$3,now(),$4)`, workerProject, remote.state.RepoID, remote.state.Current.Source.SHA256, modified)
				if err != nil {
					t.Fatal(err)
				}
			case plan.ReasonThumbnailMissing:
				remote.state.Thumbnail = nil
			case plan.ReasonAssetGap:
				remote.state.Current.Files = nil
			}
			remote.publish = func(id int64, key string, body json.RawMessage) (archiveapi.Receipt, error) {
				var p archiveapi.Publication
				if err := json.Unmarshal(body, &p); err != nil {
					return archiveapi.Receipt{}, err
				}
				if p.Source == nil {
					return archiveapi.Receipt{}, errors.New("queued collection omitted source")
				}
				return archiveapi.Receipt{ProjectID: id, RepoID: p.RepoID, PublicationID: key, Status: p.Status, PublishedAt: p.ObservedAt, ObservationID: new(int64(1)), CommitID: new("commit-1"), VersionID: &p.Source.SHA256, SourceModifiedAt: &modified, SourceObservedAt: &p.ObservedAt}, nil
			}
			if err := newTestWorker(db, scratch, archive, remote).Run(t.Context(), run, 1, 1); err != nil {
				t.Fatal(err)
			}
			var got sql.NullString
			var status string
			err := db.QueryRow("SELECT status,plan_reason FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2", run, workerProject).Scan(&status, &got)
			if err != nil || status != "complete" || !got.Valid || got.String != string(reason) {
				t.Fatalf("status=%s plan_reason=%+v want=%s err=%v", status, got, reason, err)
			}
		})
	}
}

func TestWorkerWithInjectedServicesReplaysLostReceipt(t *testing.T) {
	db, run, scratch, archive, remote := workerWithPorts(t)
	var accepted archiveapi.Receipt
	var request json.RawMessage
	var calls int
	lost := &archiveapi.Error{Kind: archiveapi.Transient, Code: "RESPONSE_LOST"}
	remote.publish = func(id int64, key string, body json.RawMessage) (archiveapi.Receipt, error) {
		calls++
		if calls > 1 {
			if key != accepted.PublicationID || id != accepted.ProjectID || !bytes.Equal(request, body) {
				return archiveapi.Receipt{}, errors.New("replayed publication changed")
			}
			return accepted, nil
		}
		var p archiveapi.Publication
		if err := json.Unmarshal(body, &p); err != nil {
			return archiveapi.Receipt{}, err
		}
		if id != workerProject || key == "" || p.Status != archiveapi.CollectionResultComplete ||
			p.Snapshot == nil || p.Snapshot.Kind != "reuse" || p.Snapshot.CommitID != remote.state.Current.CommitID ||
			p.RawMetadata == nil || p.RawMetadata.Size == 0 || objectOf(archive.sha[p.RawMetadata.SHA256]) != Object(*p.RawMetadata) {
			return archiveapi.Receipt{}, fmt.Errorf("unexpected publication for project %d: %s", id, body)
		}
		request = bytes.Clone(body)
		version := p.Source.SHA256
		observation := int64(1)
		accepted = archiveapi.Receipt{ProjectID: id, PublicationID: key, PublishedAt: p.ObservedAt, Status: p.Status,
			RepoID: p.RepoID, CommitID: &p.Snapshot.CommitID, VersionID: &version, ObservationID: &observation,
			SourceModifiedAt: remote.state.Current.Modified, SourceObservedAt: &p.ObservedAt}
		return archiveapi.Receipt{}, lost
	}
	execute := func() error { return newTestWorker(db, scratch, archive, remote).Run(t.Context(), run, 1, 1) }
	if err := execute(); err == nil {
		t.Fatal("first run settled a round that still has an unfinished task")
	}
	var status string
	var plan, hasReceipt, hasVersion bool
	readProgress := func() {
		t.Helper()
		err := db.QueryRowContext(t.Context(), `SELECT status,receipt_json IS NOT NULL,
			EXISTS(SELECT 1 FROM sync.sync_commit_plans WHERE run_id=r.run_id AND project_id=r.project_id),
			(version_id IS NOT NULL AND commit_id IS NOT NULL)
			FROM sync.collection_run_results r WHERE run_id=$1 AND project_id=$2`, run, workerProject).Scan(&status, &hasReceipt, &plan, &hasVersion)
		if err != nil {
			t.Fatal(err)
		}
	}
	readProgress()
	if status != "pending" || !plan || hasReceipt || hasVersion {
		t.Fatalf("before retry: status=%s plan=%v receipt=%v hasVersion=%v", status, plan, hasReceipt, hasVersion)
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
	if status != "complete" || plan || !hasReceipt || !hasVersion || remote.stateCalls != 1 || calls != 2 {
		t.Fatalf("after retry: status=%s plan=%v receipt=%v hasVersion=%v state calls=%d publish calls=%d", status, plan, hasReceipt, hasVersion, remote.stateCalls, calls)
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
	remote.publish = func(id int64, key string, body json.RawMessage) (archiveapi.Receipt, error) {
		var p archiveapi.Publication
		if err := json.Unmarshal(body, &p); err != nil {
			return archiveapi.Receipt{}, err
		}
		if p.Source != nil || len(p.Assets) != 0 || p.Result != "error" {
			t.Fatalf("unexpected error observation request: %s", body)
		}
		return archiveapi.Receipt{ProjectID: id, PublicationID: key, RepoID: p.RepoID, Status: p.Status,
			ObservationID: new(int64(7)), PublishedAt: p.ObservedAt, MissingAssets: []archiveapi.MissingAsset{}}, nil
	}
	source := remote.state.Current.Source
	missing := archiveapi.MissingAsset{MD5Ext: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.svg", Reason: archiveapi.MissingAssetReasonMissing}
	result := Result{
		ProjectState: ProjectState{RepoID: remote.state.RepoID, Source: File{Path: source.Path, Object: Object{SHA256: source.SHA256, Size: source.Size}}},
		Verdict:      Verdict{Status: archiveapi.CollectionResultFailed, ErrorCode: "ASSET_UNCONFIRMED", ObservedAt: time.Now().UTC(), KeepPendingSource: true},
		Modified:     remote.state.Current.Modified,
		Missing:      []archiveapi.MissingAsset{missing},
	}
	worker := newTestWorker(db, scratch, archive, remote)
	result.Reason = plan.ReasonAssetGap
	if _, err := db.Exec("UPDATE sync.collection_run_results SET status='collecting',last_failure_reason='HTTP_503' WHERE run_id=$1 AND project_id=$2", run, workerProject); err != nil {
		t.Fatal(err)
	}
	if err := worker.Publish(t.Context(), run, workerProject, result); err != nil {
		t.Fatal(err)
	}
	var decision, failure string
	if err := db.QueryRow("SELECT plan_reason,last_failure_reason FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2", run, workerProject).Scan(&decision, &failure); err != nil || decision != "ASSET_GAP" || failure != "HTTP_503" {
		t.Fatalf("decision=%q failure=%q err=%v", decision, failure, err)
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

func TestWorkerWithInjectedServicesSettlesRejections(t *testing.T) {
	for _, tc := range []struct {
		name    string
		atState bool
		err     *archiveapi.Error
	}{
		{"state permission", true, &archiveapi.Error{Kind: archiveapi.Permission, Code: "PERMISSION_DENIED"}},
		{"publication permission", false, &archiveapi.Error{Kind: archiveapi.Permission, Code: "PERMISSION_DENIED"}},
		{"publication conflict", false, &archiveapi.Error{Kind: archiveapi.Conflict, Code: "REF_CONFLICT"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, run, scratch, archive, remote := workerWithPorts(t)
			if tc.atState {
				remote.stateErr = tc.err
			}
			calls := 0
			remote.publish = func(int64, string, json.RawMessage) (archiveapi.Receipt, error) {
				calls++
				return archiveapi.Receipt{}, tc.err
			}
			if err := newTestWorker(db, scratch, archive, remote).Run(t.Context(), run, 1, 1); err != nil {
				t.Fatal(err)
			}
			var status, code string
			var plan, hasReceipt, hasVersion bool
			err := db.QueryRowContext(t.Context(), `SELECT status,error_code,receipt_json IS NOT NULL,
				EXISTS(SELECT 1 FROM sync.sync_commit_plans WHERE run_id=r.run_id AND project_id=r.project_id),
				(version_id IS NOT NULL AND commit_id IS NOT NULL)
				FROM sync.collection_run_results r WHERE run_id=$1 AND project_id=$2`, run, workerProject).Scan(&status, &code, &hasReceipt, &plan, &hasVersion)
			if err != nil {
				t.Fatal(err)
			}
			wantCalls := 1
			if tc.atState {
				wantCalls = 0
			}
			if status != "failed" || code != tc.err.Code || plan != !tc.atState || hasReceipt || hasVersion || calls != wantCalls {
				t.Fatalf("status=%s code=%s plan=%v receipt=%v hasVersion=%v publish calls=%d", status, code, plan, hasReceipt, hasVersion, calls)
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
			cause := &archiveapi.Error{Kind: archiveapi.Authentication, Code: "UNAUTHENTICATED"}
			if tc.atState {
				remote.stateErr = cause
			}
			var planned json.RawMessage
			var publicationID string
			calls := 0
			remote.publish = func(id int64, key string, body json.RawMessage) (archiveapi.Receipt, error) {
				calls++
				if calls == 1 {
					planned, publicationID = bytes.Clone(body), key
				}
				if key != publicationID || !bytes.Equal(planned, body) {
					return archiveapi.Receipt{}, errors.New("authentication retry changed the fixed publication")
				}
				if !tc.recovers || calls == 1 {
					return archiveapi.Receipt{}, cause
				}
				var p archiveapi.Publication
				if err := json.Unmarshal(body, &p); err != nil {
					return archiveapi.Receipt{}, err
				}
				version := p.Source.SHA256
				observation := int64(1)
				return archiveapi.Receipt{ProjectID: id, PublicationID: key, RepoID: p.RepoID, Status: p.Status, PublishedAt: p.ObservedAt,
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
				var receipt, hasVersion bool
				err = db.QueryRow(`SELECT status,coalesce(error_code,''),receipt_json IS NOT NULL,
 (version_id IS NOT NULL AND commit_id IS NOT NULL)
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, run, workerProject).Scan(&status, &code, &receipt, &hasVersion)
				wantStatus, wantCode := "pending", ""
				if attempt == last {
					if tc.recovers {
						wantStatus = "complete"
					} else {
						wantStatus, wantCode = "failed", "UNAUTHENTICATED"
					}
				}
				settled := attempt == last && tc.recovers
				if err != nil || status != wantStatus || code != wantCode || receipt != settled || hasVersion != settled {
					t.Fatalf("attempt %d: status=%s code=%s receipt=%v hasVersion=%v (%v)", attempt, status, code, receipt, hasVersion, err)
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
		{"unprocessable publication", &archiveapi.ResponseError{Status: http.StatusUnprocessableEntity}, "ARCHIVE_HTTP_422", 1},
		{"receipt for another project", nil, "PUBLICATION_RECEIPT_MISMATCH", 1},
		{"repair authentication", &archiveapi.Error{Kind: archiveapi.Conflict, Code: "OBJECT_REQUIRED", RepairObjects: true}, "UNAUTHENTICATED", 3},
		{"repair upload rejected", &archiveapi.Error{Kind: archiveapi.Conflict, Code: "OBJECT_REQUIRED", RepairObjects: true}, "OBJECT_HASH_MISMATCH", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, run, scratchConfig, archive, remote := workerWithPorts(t)
			raw, err := json.Marshal(scratch.MetadataSnapshot{Metadata: archiveapi.Metadata{ID: 1, Public: new(true)}})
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
			remote.publish = func(id int64, key string, body json.RawMessage) (archiveapi.Receipt, error) {
				if id == 1 {
					return archiveapi.Receipt{ProjectID: workerProject, PublicationID: key, RepoID: "scratch-1", Status: "failed"}, tc.err
				}
				var p archiveapi.Publication
				if err := json.Unmarshal(body, &p); err != nil {
					return archiveapi.Receipt{}, err
				}
				return archiveapi.Receipt{ProjectID: id, PublicationID: key, RepoID: p.RepoID, Status: p.Status,
					ObservationID: new(int64(7)), VersionID: &p.Source.SHA256, CommitID: &p.Snapshot.CommitID}, nil
			}
			for attempt := 1; attempt <= tc.attempts; attempt++ {
				err := newTestWorker(db, scratchConfig, storage, remote).Run(t.Context(), run, 1, 1)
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
