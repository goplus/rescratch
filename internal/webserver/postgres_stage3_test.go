package webserver

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lib/pq"

	api "github.com/goplus/rescratch/api/web"
	pack "github.com/goplus/rescratch/internal/export"
)

const run1 = "00000000-0000-0000-0000-000000000001"
const run4 = "00000000-0000-0000-0000-000000000004"

func migratedStage3Database(t *testing.T) (*PostgreSQLReader, *sql.Tx) {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to run migration compatibility checks")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("invalid test database configuration")
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal("test database connection failed")
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	files, err := filepath.Glob("../../migrations/*.sql")
	if err != nil || len(files) == 0 {
		t.Fatal("migration files missing")
	}
	for _, name := range files {
		body, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, string(body)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	return &PostgreSQLReader{db: tx}, tx
}

func TestStage3ReadersAgainstMigrations(t *testing.T) {
	reader, _ := migratedStage3Database(t)
	ctx := t.Context()
	for _, check := range []func(context.Context) error{reader.Check, reader.CheckHistory, reader.CheckExport, reader.CheckAdmin} {
		if err := check(ctx); err != nil {
			t.Fatal(err)
		}
	}
	items, err := reader.ListCollectionRuns(ctx, RunFilter{Limit: 1})
	if err != nil || len(items) != 0 {
		t.Fatal("empty migrated run query failed")
	}
	if _, err := reader.GetRunRequestStats(ctx, run1); !errors.Is(err, ErrCollectionRunNotFound) {
		t.Fatalf("migrated audit query failed: %v", err)
	}
	if _, err := reader.GetExportPlan(ctx, 1000, strings.Repeat("a", 64)); !errors.Is(err, ErrProjectNotFound) {
		t.Fatalf("migrated export query failed: %v", err)
	}
}

func TestExportColumnPrivilegesAndReadiness(t *testing.T) {
	reader, tx := migratedStage3Database(t)
	ctx := t.Context()
	source := []byte(`{"targets":[]}`)
	hash := fmt.Sprintf("%x", sha256.Sum256(source))
	var blobID int64
	if err := tx.QueryRowContext(ctx, `INSERT INTO mirror.blobs
 (blob_kind,hash_algorithm,content_hash,object_key,byte_size,first_seen_at,last_seen_at)
 VALUES('project','sha256',$1,'project/'||$1,$2,now(),now()) RETURNING blob_id`, hash, len(source)).Scan(&blobID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.projects
 (project_id,status_since,first_seen_at,last_observed_at) VALUES(1000,now(),now(),now());`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.project_versions
 (project_id,version_id,format,byte_size,project_blob_id,first_seen_at,complete)
 VALUES(1000,$1,'scratch3_json',$2,$3,now(),true)`, hash, len(source), blobID); err != nil {
		t.Fatal(err)
	}
	role := pq.QuoteIdentifier("export_reader_" + strings.ReplaceAll(uuid.NewString(), "-", ""))
	if _, err := tx.ExecContext(ctx, `CREATE ROLE `+role+`;
 GRANT USAGE ON SCHEMA mirror TO `+role+`;
 GRANT SELECT ON ALL TABLES IN SCHEMA mirror TO `+role+`;
 REVOKE SELECT ON mirror.project_versions FROM `+role+`;
 GRANT SELECT(project_id,version_id,format,byte_size,project_blob_id,first_seen_at,asset_count,missing_asset_count,complete)
 ON mirror.project_versions TO `+role+`;
 SET LOCAL ROLE `+role); err != nil {
		t.Fatal(err)
	}
	for _, check := range []func(context.Context) error{reader.Check, reader.CheckHistory, reader.CheckExport, reader.CheckAdmin} {
		if err := check(ctx); err != nil {
			t.Fatalf("readiness rejected the required column grants: %v", err)
		}
	}
	plan, err := reader.GetExportPlan(ctx, 1000, hash[:8])
	if err != nil || plan.Manifest.ProjectID != 1000 || plan.Manifest.VersionID != hash {
		t.Fatalf("export planning with column grants failed: %+v %v", plan.Manifest, err)
	}
	if _, err := pack.Prepare(plan); err != nil {
		t.Fatal(err)
	}
	blobs := blobReaderFunc(func(_ context.Context, id int64) (io.ReadCloser, error) {
		if id != blobID {
			return nil, ErrArchivedObjectLost
		}
		return io.NopCloser(bytes.NewReader(source)), nil
	})
	h, err := NewHandler(reader, false, WithBlobReader(blobs))
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/projects/1000/versions/"+hash+"/export", nil))
	if w.Code != 200 {
		t.Fatalf("export with column privileges returned %d: %s", w.Code, w.Body)
	}
	if _, err := zip.NewReader(bytes.NewReader(w.Body.Bytes()), int64(w.Body.Len())); err != nil {
		t.Fatalf("column-authorized export did not produce a ZIP: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `RESET ROLE;
 REVOKE SELECT ON mirror.project_version_assets FROM `+role+`;
 SET LOCAL ROLE `+role); err != nil {
		t.Fatal(err)
	}
	if err := reader.CheckExport(ctx); err == nil {
		t.Fatal("readiness must reject missing export asset permissions")
	}
}

func TestCollectionRunCursorIndexAfterMigration(t *testing.T) {
	reader, tx := migratedStage3Database(t)
	ctx := t.Context()
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.collection_runs
 (run_id,config_path,config_sha256,configured_project_count,status,started_at,requested_rps,worker_count)
 SELECT md5(n::text)::uuid,'fixture',repeat('a',64),1,'succeeded',
 '2026-12-03T00:00:00Z'::timestamptz-(n/10)*interval '1 second',1,1
 FROM generate_series(1,3000) n;
 ANALYZE mirror.collection_runs;`); err != nil {
		t.Fatal(err)
	}
	first, err := reader.ListCollectionRuns(ctx, RunFilter{Limit: 200})
	if err != nil || len(first) != 200 {
		t.Fatalf("first page: %d items, %v", len(first), err)
	}
	last := first[len(first)-1]
	next, err := reader.ListCollectionRuns(ctx, RunFilter{BeforeAt: &last.StartedAt, BeforeID: last.RunID, Limit: 200})
	if err != nil || len(next) != 200 {
		t.Fatalf("next page: %d items, %v", len(next), err)
	}
	if next[0].StartedAt.After(last.StartedAt) ||
		(next[0].StartedAt.Equal(last.StartedAt) && next[0].RunID >= last.RunID) {
		t.Fatal("cursor repeated or reordered runs at the page boundary")
	}
	var plan string
	if err := tx.QueryRowContext(ctx, `EXPLAIN (FORMAT JSON) `+runSummaryProjection+`
 WHERE (r.started_at,r.run_id)<($1,$2::uuid)
 ORDER BY r.started_at DESC,r.run_id DESC LIMIT 50`, last.StartedAt, last.RunID).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(plan, "collection_runs_cursor_idx") || !strings.Contains(plan, "Index Cond") {
		t.Fatalf("cursor did not seek using the full sort key: %s", plan)
	}
}

const stage3TestSchema = `
ALTER TABLE mirror.blobs ADD COLUMN blob_kind text, ADD COLUMN hash_algorithm text, ADD COLUMN content_hash text;
CREATE TABLE mirror.raw_metadata_snapshots(project_id bigint,observed_at timestamptz,blob_id bigint,source_observation_id bigint);
CREATE TABLE mirror.collection_runs(run_id uuid PRIMARY KEY,config_sha256 text,configured_project_count integer,
 status text,started_at timestamptz,finished_at timestamptz,throttle_count integer,pause_count integer,control_events jsonb);
ALTER TABLE mirror.collection_run_results ADD COLUMN version_id char(64),ADD COLUMN missing_asset_count integer DEFAULT 0,
 ADD COLUMN attempt_count integer DEFAULT 0,ADD COLUMN error_code text,ADD COLUMN started_at timestamptz,ADD COLUMN finished_at timestamptz;
UPDATE mirror.collection_run_results SET missing_asset_count=jsonb_array_length(missing_assets);
CREATE TABLE mirror.request_attempts(request_id bigint PRIMARY KEY,run_id uuid,endpoint_kind text,http_status smallint,
 first_byte_ms bigint,duration_ms bigint,response_bytes bigint,retry_number integer,target_identifier text);
INSERT INTO mirror.collection_runs VALUES
 ('00000000-0000-0000-0000-000000000001',repeat('a',64),6,'running','2026-12-03T00:00:00Z',NULL,1,1,
 '[{"at":"2026-12-03T00:01:00Z","action":"throttle","reason":"baseline","previous_rps":4,"new_rps":2}]'),
 ('00000000-0000-0000-0000-000000000002',repeat('a',64),1,'succeeded','2026-12-03T01:00:00Z','2026-12-03T02:00:00Z',0,0,'[]'),
 ('00000000-0000-0000-0000-000000000003',repeat('a',64),1,'succeeded','2026-12-03T01:00:00Z','2026-12-03T02:00:00Z',0,0,'[]');
INSERT INTO mirror.collection_run_results(run_id,project_id,status,missing_assets,attempt_count,error_code) VALUES
 ('00000000-0000-0000-0000-000000000001',101,'pending','[]',0,NULL),
 ('00000000-0000-0000-0000-000000000001',102,'collecting','[]',1,NULL),
 ('00000000-0000-0000-0000-000000000001',103,'complete','[]',1,NULL),
 ('00000000-0000-0000-0000-000000000001',104,'inaccessible','[]',1,NULL),
 ('00000000-0000-0000-0000-000000000001',105,'failed','[]',2,'PROJECT_FILE_FORBIDDEN');
INSERT INTO mirror.request_attempts VALUES
 (1,'00000000-0000-0000-0000-000000000001','metadata',200,0,0,10,0,'internal target'),
 (2,'00000000-0000-0000-0000-000000000001','metadata',429,20,20,NULL,1,'internal target'),
 (3,'00000000-0000-0000-0000-000000000001','metadata',500,40,100,30,2,'internal target'),
 (4,'00000000-0000-0000-0000-000000000001','asset_backup',NULL,NULL,5,NULL,0,'internal target'),
 (5,'00000000-0000-0000-0000-000000000001','metadata',404,80,200,5,0,'internal target'),
 (6,'00000000-0000-0000-0000-000000000001','thumbnail',200,0,0,0,0,'internal target');
`

type stage3Fixture struct {
	hash, asset1, asset2 string
	data                 map[int64][]byte
}

func stage3Database(t *testing.T) (*PostgreSQLReader, *sql.Tx, stage3Fixture) {
	t.Helper()
	reader, tx := historyDatabase(t)
	ctx := context.Background()
	if _, err := tx.ExecContext(ctx, stage3TestSchema); err != nil {
		t.Fatal(err)
	}
	source := []byte("{ \n \"targets\": [], \"meta\": {} }\n")
	a1, a2 := []byte("picture"), []byte("sound")
	meta := []byte(`{"id":1000,"title":"first metadata"}`)
	sum := sha256.Sum256(source)
	m1, m2 := md5.Sum(a1), md5.Sum(a2)
	ms := sha256.Sum256(meta)
	f := stage3Fixture{hash: hex.EncodeToString(sum[:]), asset1: hex.EncodeToString(m1[:]) + ".png", asset2: hex.EncodeToString(m2[:]) + ".wav", data: map[int64][]byte{1001: source, 1002: a1, 1003: a2, 1004: meta}}
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.projects(project_id,title,status,current_version_id) VALUES(1000,'export project','active',$1)`, f.hash); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.project_versions VALUES(1000,$1,'scratch3_json',$2,'2026-12-03T00:00:00Z',2,1,false,1001)`, f.hash, len(source)); err != nil {
		t.Fatal(err)
	}
	for _, b := range []struct {
		id                    int64
		kind, algorithm, hash string
		data                  []byte
	}{
		{1001, "project", "sha256", f.hash, source}, {1002, "asset", "md5", hex.EncodeToString(m1[:]), a1},
		{1003, "asset", "md5", hex.EncodeToString(m2[:]), a2}, {1004, "raw_metadata", "sha256", hex.EncodeToString(ms[:]), meta},
	} {
		if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.blobs(blob_id,byte_size,verification_status,blob_kind,hash_algorithm,content_hash) VALUES($1,$2,'verified',$3,$4,$5)`, b.id, len(b.data), b.kind, b.algorithm, b.hash); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.assets VALUES($1,1002),($2,NULL)`, f.asset1, f.asset2); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.project_version_assets VALUES(1000,$3,$1,'ok'),(1000,$3,$2,'missing')`, f.asset1, f.asset2, f.hash); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `
 INSERT INTO mirror.raw_metadata_snapshots VALUES(1000,'2026-12-03T00:00:00Z',1004,1),(1000,'2026-12-03T02:00:00Z',303,2);
 INSERT INTO mirror.collection_runs VALUES('00000000-0000-0000-0000-000000000004',repeat('a',64),1,'succeeded','2026-12-03T02:00:00Z','2026-12-03T03:00:00Z',0,0,'[]');`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `
 INSERT INTO mirror.collection_run_results(run_id,project_id,status,version_id,missing_asset_count,missing_assets,attempt_count)
 VALUES('00000000-0000-0000-0000-000000000004',1000,'partial',$1,1,jsonb_build_array(jsonb_build_object('md5ext',$2::text,'reason','missing')),1)`, f.hash, f.asset2); err != nil {
		t.Fatal(err)
	}
	return reader, tx, f
}

func repairStage3(t *testing.T, tx *sql.Tx, f stage3Fixture) {
	t.Helper()
	for _, q := range []string{`UPDATE mirror.assets SET blob_id=1003 WHERE md5ext=$1`, `UPDATE mirror.project_version_assets SET status='ok' WHERE project_id=1000 AND md5ext=$1`} {
		if _, err := tx.Exec(q, f.asset2); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(`UPDATE mirror.project_versions SET missing_asset_count=0,complete=true WHERE project_id=1000`); err != nil {
		t.Fatal(err)
	}
}

func TestPostgreSQLAdminAuditQueries(t *testing.T) {
	reader, _, _ := stage3Database(t)
	ctx := context.Background()
	if err := reader.CheckAdmin(ctx); err != nil {
		t.Fatal(err)
	}
	if err := reader.CheckExport(ctx); err != nil {
		t.Fatal(err)
	}
	run, err := reader.GetCollectionRun(ctx, run1)
	if err != nil || run.ConfiguredProjectCount != 6 || run.PendingCount != 1 || run.CollectingCount != 1 || run.CompleteCount != 1 || run.PartialCount != 1 || run.InaccessibleCount != 1 || run.FailedCount != 1 {
		t.Fatalf("audit state totals incorrect: %+v %v", run, err)
	}
	if len(run.ControlEvents) != 1 || run.ControlEvents[0].PreviousRPS == nil || *run.ControlEvents[0].PreviousRPS != 4 ||
		run.ControlEvents[0].NewRPS == nil || *run.ControlEvents[0].NewRPS != 2 || run.FinishedAt != nil {
		t.Fatal("control events/unknown finish were lost")
	}
	filter := RunFilter{Limit: 1}
	for _, want := range []string{run4, "00000000-0000-0000-0000-000000000003", "00000000-0000-0000-0000-000000000002", run1} {
		items, err := reader.ListCollectionRuns(ctx, filter)
		if err != nil || len(items) != 1 || items[0].RunID != want {
			t.Fatalf("run cursor order mismatch: %+v %v", items, err)
		}
		filter.BeforeAt, filter.BeforeID = &items[0].StartedAt, items[0].RunID
	}
	results, err := reader.ListCollectionRunResults(ctx, run1, RunResultFilter{Limit: 10})
	if err != nil || len(results) != 6 || results[0].Status != "partial" || results[1].AttemptCount != 0 || results[1].MissingAssets == nil || results[5].ErrorCode != "PROJECT_FILE_FORBIDDEN" {
		t.Fatalf("results lost audit data: %+v %v", results, err)
	}
	only, err := reader.ListCollectionRunResults(ctx, run1, RunResultFilter{Status: "failed", AfterID: 104, Limit: 1})
	if err != nil || len(only) != 1 || only[0].ProjectID != 105 {
		t.Fatal("result filtering failed")
	}
	stats, err := reader.GetRunRequestStats(ctx, run1)
	if err != nil || len(stats.Items) != 3 {
		t.Fatalf("request stats failed: %+v %v", stats, err)
	}
	backup, metadata := stats.Items[0], stats.Items[1]
	if backup.FirstByteP50Ms != nil || backup.FirstByteP95Ms != nil || backup.DurationP50Ms == nil || *backup.DurationP50Ms != 5 || backup.ResponseBytes != 0 {
		t.Fatal("unknown latencies must be null independently of duration")
	}
	if metadata.RequestCount != 4 || metadata.Status2xxCount != 1 || metadata.Status404Count != 1 || metadata.Status429Count != 1 || metadata.Status5xxCount != 1 || metadata.RetryCount != 2 || metadata.ResponseBytes != 45 || *metadata.FirstByteP50Ms != 20 || *metadata.FirstByteP95Ms != 80 || *metadata.DurationP95Ms != 200 {
		t.Fatalf("request audit aggregates incorrect: %+v", metadata)
	}
	if stats.Items[2].FirstByteP50Ms == nil || *stats.Items[2].FirstByteP50Ms != 0 || stats.Items[2].DurationP95Ms == nil || *stats.Items[2].DurationP95Ms != 0 {
		t.Fatal("measured zero latency must not become null")
	}
	empty, err := reader.GetRunRequestStats(ctx, run4)
	if err != nil || len(empty.Items) != 0 || empty.Items == nil {
		t.Fatal("no audit rows must produce an empty array")
	}
	unknown := "00000000-0000-0000-0000-000000000099"
	if _, err := reader.GetCollectionRun(ctx, unknown); !errors.Is(err, ErrCollectionRunNotFound) {
		t.Fatal("missing run not detected")
	}
	if _, err := reader.ListCollectionRunResults(ctx, unknown, RunResultFilter{Limit: 10}); !errors.Is(err, ErrCollectionRunNotFound) {
		t.Fatal("missing results run not detected")
	}
	if _, err := reader.GetRunRequestStats(ctx, unknown); !errors.Is(err, ErrCollectionRunNotFound) {
		t.Fatal("missing stats run not detected")
	}
}

func TestRunControlEventsPreserveUnknownAndZero(t *testing.T) {
	reader, tx, _ := stage3Database(t)
	if _, err := tx.Exec(`UPDATE mirror.collection_runs SET control_events='[
 {"action":"pause","reason":"upstream"},
 {"at":"2026-12-03T00:01:00Z","action":"pause","reason":"manual","previous_rps":1,"new_rps":0}
 ]' WHERE run_id=$1::uuid`, run1); err != nil {
		t.Fatal(err)
	}
	run, err := reader.GetCollectionRun(t.Context(), run1)
	if err != nil || len(run.ControlEvents) != 2 {
		t.Fatalf("control events: %+v %v", run, err)
	}
	unknown, known := run.ControlEvents[0], run.ControlEvents[1]
	if unknown.At != nil || unknown.PreviousRPS != nil || unknown.NewRPS != nil ||
		known.At == nil || known.NewRPS == nil || *known.NewRPS != 0 {
		t.Fatal("unknown event fields and observed zero must remain distinct")
	}
	raw, err := json.Marshal(run.ControlEvents)
	if err != nil {
		t.Fatal(err)
	}
	var events []map[string]any
	if err := json.Unmarshal(raw, &events); err != nil {
		t.Fatal(err)
	}
	if _, ok := events[0]["at"]; ok {
		t.Fatal("unknown event time must be omitted")
	}
	if _, ok := events[0]["newRps"]; ok || events[1]["newRps"] != float64(0) {
		t.Fatal("unknown event rate must be omitted while a known zero is returned")
	}
}

func readZIP(t *testing.T, data []byte) map[string][]byte {
	t.Helper()
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	result := map[string][]byte{}
	for _, f := range z.File {
		body, e := f.Open()
		if e != nil {
			t.Fatal(e)
		}
		payload, e := io.ReadAll(body)
		_ = body.Close()
		if e != nil {
			t.Fatal(e)
		}
		result[f.Name] = payload
	}
	return result
}

func TestPostgreSQLExportHTTPAndConcurrentRepair(t *testing.T) {
	reader, tx, f := stage3Database(t)
	ctx := context.Background()
	// A later observation at the same timestamp must not change this version's export.
	if _, err := tx.Exec(`INSERT INTO mirror.observations(observation_id,project_id,version_id,result,observed_at)
 VALUES(10000,1000,$1,'ok','2026-12-03T00:00:00Z');
`, f.hash); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO mirror.raw_metadata_snapshots VALUES(1000,'2026-12-03T00:00:00Z',303,10001)`); err != nil {
		t.Fatal(err)
	}
	plan, err := reader.GetExportPlan(ctx, 1000, f.hash[:8])
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Files) != 3 || len(plan.Manifest.MissingAssets) != 1 || plan.Files[1].Path != "source/project.json" {
		t.Fatalf("first-observation metadata snapshot or files incorrect: %+v", plan)
	}
	archive, err := pack.Prepare(plan)
	if err != nil {
		t.Fatal(err)
	}
	var opened int
	var repair bool
	blobs := blobReaderFunc(func(_ context.Context, id int64) (io.ReadCloser, error) {
		opened++
		if repair {
			repair = false
			repairStage3(t, tx, f)
		}
		payload, ok := f.data[id]
		if !ok {
			return nil, ErrArchivedObjectLost
		}
		return io.NopCloser(bytes.NewReader(payload)), nil
	})
	h, err := NewHandler(reader, false, WithBlobReader(blobs))
	if err != nil {
		t.Fatal(err)
	}
	base := "/api/v1/projects/1000/versions/" + f.hash + "/export"
	r := httptest.NewRequest("GET", base, nil)
	r.Header.Set("If-None-Match", "*")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	assertError(t, w, 409, "VERSION_INCOMPLETE")
	if opened != 0 {
		t.Fatal("incomplete rejection must not read storage")
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", base+"?allowIncomplete=true", nil))
	if w.Code != 200 || w.Header().Get("ETag") != archive.ETag() {
		t.Fatalf("partial export failed: %d %s", w.Code, w.Body.String())
	}
	files := readZIP(t, w.Body.Bytes())
	var manifest api.ExportManifest
	if err := json.Unmarshal(files["source/version.json"], &manifest); err != nil {
		t.Fatal(err)
	}
	if len(manifest.Assets) != 2 || len(manifest.MissingAssets) != 1 || !bytes.Equal(files["project.json"], f.data[1001]) || !bytes.Equal(files["source/project.json"], f.data[1004]) {
		t.Fatal("export bytes/layout or missing list changed")
	}
	before := opened
	r = httptest.NewRequest("GET", base+"?allowIncomplete=true", nil)
	r.Header.Set("If-None-Match", archive.ETag())
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 304 || w.Body.Len() != 0 || opened != before {
		t.Fatal("same manifest must return 304 without reading objects")
	}
	// 下载期间补件：本次清单仍缺件，下次导出才使用新素材。
	repair = true
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", base+"?allowIncomplete=true", nil))
	if w.Code != 200 || w.Header().Get("ETag") != archive.ETag() {
		t.Fatal("concurrent repair changed a pinned response")
	}
	files = readZIP(t, w.Body.Bytes())
	if _, ok := files[f.asset2]; ok {
		t.Fatal("new asset mixed into the old export")
	}
	r = httptest.NewRequest("GET", base, nil)
	r.Header.Set("If-None-Match", archive.ETag())
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 200 || w.Header().Get("ETag") == archive.ETag() {
		t.Fatal("same source hash after repair must return new ZIP and ETag")
	}
	files = readZIP(t, w.Body.Bytes())
	if !bytes.Equal(files[f.asset2], f.data[1003]) {
		t.Fatal("repaired asset missing from new ZIP")
	}
	old, err := reader.ListCollectionRunResults(ctx, run4, RunResultFilter{Limit: 10})
	if err != nil || len(old) != 1 || len(old[0].MissingAssets) != 1 {
		t.Fatal("repair rewrote an old run's missing asset snapshot")
	}
	withoutStorage, _ := NewHandler(reader, false)
	r = httptest.NewRequest("GET", base, nil)
	r.Header.Set("If-None-Match", "*")
	w = httptest.NewRecorder()
	withoutStorage.ServeHTTP(w, r)
	assertError(t, w, 503, "SERVICE_UNAVAILABLE")
	for _, suffix := range []string{"?format=", "?format=sb3", "?allowIncomplete=1", "?allowIncomplete=", "?allowIncomplete=true&allowIncomplete=false", "?other=x"} {
		assertError(t, request(t, h, "GET", base+suffix), 400, "INVALID_ARGUMENT")
	}
	assertError(t, request(t, h, "POST", base), 405, "METHOD_NOT_ALLOWED")
	if _, err := reader.GetExportPlan(ctx, 999, f.hash); !errors.Is(err, ErrProjectNotFound) {
		t.Fatal("missing project confused with version")
	}
	if _, err := reader.GetExportPlan(ctx, 1000, strings.Repeat("f", 64)); !errors.Is(err, ErrVersionNotFound) {
		t.Fatal("missing version confused with project")
	}
}

func TestPostgreSQLExportPlanBoundaries(t *testing.T) {
	reader, tx, f := stage3Database(t)
	ctx := context.Background()
	if _, err := tx.Exec(`DELETE FROM mirror.raw_metadata_snapshots WHERE project_id=1000`); err != nil {
		t.Fatal(err)
	}
	plan, err := reader.GetExportPlan(ctx, 1000, f.hash)
	if err != nil || len(plan.Files) != 2 {
		t.Fatal("missing optional metadata must not prevent export planning")
	}
	if _, err := pack.Prepare(plan); err != nil {
		t.Fatal(err)
	}
	extraHash := f.hash[:63] + "f"
	if extraHash == f.hash {
		extraHash = f.hash[:63] + "e"
	}
	if _, err := tx.Exec(`INSERT INTO mirror.project_versions VALUES(1000,$1,'scratch3_json',1,now(),0,0,true,1001)`, extraHash); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetExportPlan(ctx, 1000, f.hash[:8]); !errors.Is(err, ErrAmbiguousVersion) {
		t.Fatal("export must reject ambiguous source prefixes")
	}
	if _, err := tx.Exec(`UPDATE mirror.project_versions SET asset_count=999 WHERE version_id=$1`, f.hash); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetExportPlan(ctx, 1000, f.hash); !errors.Is(err, ErrStorageUnavailable) {
		t.Fatal("inconsistent stored asset counts must fail")
	}
	if _, err := tx.Exec(`UPDATE mirror.project_versions SET asset_count=2 WHERE version_id=$1`, f.hash); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`UPDATE mirror.blobs SET verification_status='missing' WHERE blob_id=1001`); err != nil {
		t.Fatal(err)
	}
	plan, err = reader.GetExportPlan(ctx, 1000, f.hash)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pack.Prepare(plan); err == nil {
		t.Fatal("unavailable original source must never be exported as a complete object")
	}
}
