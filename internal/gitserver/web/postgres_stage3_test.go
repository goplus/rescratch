package web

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
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/web"
	pack "github.com/goplus/rescratch/internal/archive/export"
	"github.com/goplus/rescratch/internal/gitserver/catalog/read"
	"github.com/lib/pq"
)

const run1 = "00000000-0000-0000-0000-000000000001"

func migratedStage3Database(t *testing.T) (*read.Reader, *sql.Tx) {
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
	files, err := filepath.Glob("../../../migrations/*.sql")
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
	return readerInTx(t, tx), tx
}

func TestStage3ReadersAgainstMigrations(t *testing.T) {
	reader, _ := migratedStage3Database(t)
	ctx := t.Context()
	for _, check := range []func(context.Context) error{reader.Check, reader.CheckHistory, reader.CheckExport} {
		if err := check(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := reader.GetExportPlan(ctx, 1000, strings.Repeat("a", 64), 0); !errors.Is(err, ErrProjectNotFound) {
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
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.repositories(repo_id) VALUES('scratch-1000');
 INSERT INTO mirror.projects
 (project_id,status_since,first_seen_at,last_observed_at,repo_id) VALUES(1000,now(),now(),now(),'scratch-1000');`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO mirror.repository_objects VALUES('scratch-1000',$1,$2)`, hash, blobID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO mirror.repository_commits(repo_id,commit_id,operation_id,mode,tree_digest,files)
 VALUES('scratch-1000','first','first','detached',$1,jsonb_build_array(jsonb_build_object('path','project.json','sha256',$1::text,'size',$2::bigint)))`, hash, len(source)); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.project_versions
 (project_id,version_id,format,byte_size,project_blob_id,first_seen_at,complete,repo_id,commit_id)
 VALUES(1000,$1,'scratch3_json',$2,$3,now(),true,'scratch-1000','first')`, hash, len(source), blobID); err != nil {
		t.Fatal(err)
	}
	role := pq.QuoteIdentifier("export_reader_" + strings.ReplaceAll(uuid.NewString(), "-", ""))
	if _, err := tx.ExecContext(ctx, `CREATE ROLE `+role+`;
 GRANT USAGE ON SCHEMA mirror TO `+role+`;
 GRANT SELECT ON ALL TABLES IN SCHEMA mirror TO `+role+`;
 REVOKE SELECT ON mirror.project_versions FROM `+role+`;
 GRANT SELECT(repo_id,commit_id,project_id,version_id,format,byte_size,project_blob_id,first_seen_at,asset_count,missing_asset_count,complete)
 ON mirror.project_versions TO `+role+`;
 SET LOCAL ROLE `+role); err != nil {
		t.Fatal(err)
	}
	for _, check := range []func(context.Context) error{reader.Check, reader.CheckHistory, reader.CheckExport} {
		if err := check(ctx); err != nil {
			t.Fatalf("readiness rejected the required column grants: %v", err)
		}
	}
	plan, err := reader.GetExportPlan(ctx, 1000, hash[:8], 0)
	if err != nil || plan.Manifest.ProjectID != 1000 || plan.Manifest.VersionID != hash {
		t.Fatalf("export planning with column grants failed: %+v %v", plan.Manifest, err)
	}
	if _, err := pack.Prepare(plan); err != nil {
		t.Fatal(err)
	}
	blobs := objectReaderFunc(func(_ context.Context, id string) (io.ReadCloser, int64, error) {
		if id != hash {
			return nil, 0, ErrArchivedObjectLost
		}
		return io.NopCloser(bytes.NewReader(source)), int64(len(source)), nil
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

const stage3TestSchema = `
ALTER TABLE mirror.blobs ADD COLUMN blob_kind text;
CREATE TABLE mirror.raw_metadata_snapshots(project_id bigint,observed_at timestamptz,blob_id bigint,source_observation_id bigint);
`

type stage3Fixture struct {
	hash, asset1, asset2 string
	data                 map[int64][]byte
}

func (f stage3Fixture) byDigest(digest string) ([]byte, bool) {
	for _, body := range f.data {
		if testDigest(body) == digest {
			return body, true
		}
	}
	return nil, false
}

func stage3Database(t *testing.T) (*read.Reader, *sql.Tx, stage3Fixture) {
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
 INSERT INTO mirror.raw_metadata_snapshots VALUES(1000,'2026-12-03T00:00:00Z',1004,1),(1000,'2026-12-03T02:00:00Z',303,2)`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec("UPDATE mirror.projects SET repo_id='scratch-1000' WHERE project_id=1000"); err != nil {
		t.Fatal(err)
	}
	for id, body := range f.data {
		if _, err := tx.Exec(`INSERT INTO mirror.repository_objects VALUES('scratch-1000',$1,$2)`, testDigest(body), id); err != nil {
			t.Fatal(err)
		}
	}
	snapshotFixtureVersions(t, tx)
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
	snapshotFixtureVersions(t, tx)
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
	plan, err := reader.GetExportPlan(ctx, 1000, f.hash[:8], 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Files) != 3 || len(plan.Manifest.MissingAssets) != 1 || !slices.ContainsFunc(plan.Files, func(file pack.File) bool {
		return file.Path == "source/project.json" && file.SHA256 == testDigest(f.data[1004])
	}) {
		t.Fatalf("first-observation metadata snapshot or files incorrect: %+v", plan)
	}
	archive, err := pack.Prepare(plan)
	if err != nil {
		t.Fatal(err)
	}
	var opened int
	var repair bool
	blobs := objectReaderFunc(func(_ context.Context, id string) (io.ReadCloser, int64, error) {
		opened++
		if repair {
			repair = false
			repairStage3(t, tx, f)
		}
		payload, ok := f.byDigest(id)
		if !ok {
			return nil, 0, ErrArchivedObjectLost
		}
		return io.NopCloser(bytes.NewReader(payload)), int64(len(payload)), nil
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
	if _, err := reader.GetExportPlan(ctx, 999, f.hash, 0); !errors.Is(err, ErrProjectNotFound) {
		t.Fatal("missing project confused with version")
	}
	if _, err := reader.GetExportPlan(ctx, 1000, strings.Repeat("f", 64), 0); !errors.Is(err, ErrVersionNotFound) {
		t.Fatal("missing version confused with project")
	}
}

func TestPostgreSQLExportPlanBoundaries(t *testing.T) {
	reader, tx, f := stage3Database(t)
	ctx := context.Background()
	if _, err := tx.Exec(`DELETE FROM mirror.raw_metadata_snapshots WHERE project_id=1000`); err != nil {
		t.Fatal(err)
	}
	plan, err := reader.GetExportPlan(ctx, 1000, f.hash, 0)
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
	if _, err := reader.GetExportPlan(ctx, 1000, f.hash[:8], 0); !errors.Is(err, ErrAmbiguousVersion) {
		t.Fatal("export must reject ambiguous source prefixes")
	}
	if _, err := tx.Exec(`UPDATE mirror.project_versions SET asset_count=999 WHERE version_id=$1`, f.hash); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetExportPlan(ctx, 1000, f.hash, 0); !errors.Is(err, ErrStorageUnavailable) {
		t.Fatal("inconsistent stored asset counts must fail")
	}
	if _, err := tx.Exec(`UPDATE mirror.project_versions SET asset_count=2 WHERE version_id=$1`, f.hash); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`UPDATE mirror.blobs SET verification_status='missing' WHERE blob_id=1001`); err != nil {
		t.Fatal(err)
	}
	plan, err = reader.GetExportPlan(ctx, 1000, f.hash, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pack.Prepare(plan); err == nil {
		t.Fatal("unavailable original source must never be exported as a complete object")
	}
}

func TestPostgreSQLLegacyHistoryFiles(t *testing.T) {
	reader, tx, f := stage3Database(t)
	const observationID, historyID = 10005, 10006
	metadata := []byte(`{"id":1000,"title":"return observation"}`)
	f.data[1005] = metadata
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := tx.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO mirror.blobs(blob_id,byte_size,verification_status,blob_kind,hash_algorithm,content_hash)
 VALUES(1005,$1,'verified','raw_metadata','sha256',$2)`, len(metadata), fmt.Sprintf("%x", sha256.Sum256(metadata)))
	exec(`INSERT INTO mirror.repository_objects VALUES('scratch-1000',$1,1005)`, testDigest(metadata))
	exec(`INSERT INTO mirror.observations(observation_id,project_id,version_id,result,observed_at,files_complete,missing_assets)
 VALUES($1,1000,$2,'ok','2026-12-03T03:00:00Z',false,jsonb_build_array(jsonb_build_object('md5ext',$3::text,'reason','bad_hash')))`, observationID, f.hash, f.asset2)
	exec(`INSERT INTO mirror.version_history(history_id,project_id,version_id,observed_at,reason,observation_id)
 VALUES($1,1000,$2,'2026-12-03T03:00:00Z','content_reverted',$3)`, historyID, f.hash, observationID)
	exec(`INSERT INTO mirror.raw_metadata_snapshots VALUES(1000,'2026-12-03T03:00:00Z',1005,$1)`, observationID)
	repairStage3(t, tx, f)
	exec(`UPDATE mirror.blobs SET blob_kind='repository',hash_algorithm='sha256',content_hash=$1 WHERE blob_id=1002`, fmt.Sprintf("%x", sha256.Sum256(f.data[1002])))

	h, err := NewHandler(reader, false, WithBlobReader(objectReaderFunc(func(_ context.Context, id string) (io.ReadCloser, int64, error) {
		body, ok := f.byDigest(id)
		if !ok {
			return nil, 0, ErrArchivedObjectLost
		}
		return io.NopCloser(bytes.NewReader(body)), int64(len(body)), nil
	})))
	if err != nil {
		t.Fatal(err)
	}
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		return w
	}
	base := "/api/v1/projects/1000/versions/" + f.hash
	query := fmt.Sprintf("?historyId=%d", historyID)
	detail := get(base + query)
	var version api.ProjectVersionDetailResponse
	if detail.Code != 200 || json.Unmarshal(detail.Body.Bytes(), &version) != nil ||
		version.Version.Complete || version.Version.MissingAssetCount != 1 ||
		len(version.MissingAssets) != 1 || version.MissingAssets[0].MD5Ext != f.asset2 || version.MissingAssets[0].Reason != "bad_hash" {
		t.Fatalf("version detail does not preserve the observation: %d %s", detail.Code, detail.Body)
	}
	assertError(t, get(base+"/assets/"+f.asset2+query), 404, "ASSET_NOT_FOUND")
	if w := get(base + "/assets/" + f.asset2); w.Code != 200 || !bytes.Equal(w.Body.Bytes(), f.data[1003]) {
		t.Fatalf("current version lost its repaired asset: %d %s", w.Code, w.Body)
	}
	assertError(t, get(base+"/export"+query), 409, "VERSION_INCOMPLETE")
	archive := get(base + "/export" + query + "&allowIncomplete=true")
	if archive.Code != 200 {
		t.Fatalf("historical zip: %d %s", archive.Code, archive.Body)
	}
	files := readZIP(t, archive.Body.Bytes())
	if _, ok := files[f.asset2]; ok || !bytes.Equal(files["source/project.json"], metadata) ||
		!bytes.Equal(files[f.asset1], f.data[1002]) || !bytes.Equal(files["project.json"], f.data[1001]) {
		t.Fatal("historical zip does not match the observation")
	}

	exec(`UPDATE mirror.observations SET missing_assets=NULL WHERE observation_id=$1`, observationID)
	for _, path := range []string{base, base + "/assets/" + f.asset1, base + "/export"} {
		assertError(t, get(path+query), 409, "HISTORY_SNAPSHOT_UNAVAILABLE")
	}
	if w := get(base + "/raw" + query); w.Code != 200 || !bytes.Equal(w.Body.Bytes(), f.data[1001]) {
		t.Fatalf("historical source: %d %s", w.Code, w.Body)
	}
}
