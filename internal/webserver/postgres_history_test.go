package webserver

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/web"
)

const historyTestSchema = `
SET LOCAL TIME ZONE 'UTC';
CREATE SCHEMA mirror;
CREATE TABLE mirror.projects (
 project_id bigint PRIMARY KEY, title text, description text, instructions text,
 author_username text, remix_parent_id bigint, remix_root_id bigint,
 created_at timestamptz, shared_at timestamptz, first_seen_at timestamptz,
 last_observed_at timestamptz, status text, current_version_id char(64));
CREATE TABLE mirror.project_versions (
 project_id bigint, version_id char(64), format text, byte_size bigint,
 first_seen_at timestamptz, asset_count integer, missing_asset_count integer, complete boolean,
 PRIMARY KEY(project_id,version_id));
CREATE TABLE mirror.observations (
 observation_id bigint PRIMARY KEY, project_id bigint, version_id char(64), result text,
 observed_at timestamptz, upstream_modified_at timestamptz);
CREATE INDEX observations_project_idx ON mirror.observations(project_id,observed_at DESC);
CREATE INDEX observations_project_version_ok_idx
 ON mirror.observations(project_id,version_id,observed_at DESC,observation_id DESC)
 INCLUDE(upstream_modified_at) WHERE result='ok';
CREATE TABLE mirror.project_metric_history (
 metric_id bigint PRIMARY KEY, project_id bigint, valid_to timestamptz,
 source_observation_id bigint, views bigint, loves bigint, favorites bigint, remixes bigint, comments bigint);
CREATE TABLE mirror.project_attribute_history (
 attribute_id bigint PRIMARY KEY, project_id bigint, valid_from timestamptz, valid_to timestamptz,
 title text, description text, instructions text, thumbnail_blob_id bigint);
INSERT INTO mirror.projects(project_id,title,status,current_version_id,first_seen_at,last_observed_at,remix_parent_id) VALUES
 (100,'Alpha 100%_ game','active',repeat('a',64),'2026-12-02T00:00:00Z','2026-12-02T02:00:00Z',9999),
 (200,'alpha partial','gone',repeat('a',64),NULL,NULL,NULL),
 (300,NULL,'error',NULL,NULL,NULL,NULL);
UPDATE mirror.projects SET description = 'Project details', instructions = '',
 author_username = 'author-100', remix_root_id = 8888,
 created_at = '2026-12-01T00:00:00Z', shared_at = '2026-12-01T01:00:00Z'
 WHERE project_id = 100;
INSERT INTO mirror.project_versions VALUES
 (100,repeat('a',64),'scratch3_json',2147483648,'2026-12-02T00:00:00Z',2,0,true),
 (100,repeat('b',64),'scratch3_json',12,'2026-12-02T01:00:00Z',2,1,false),
 (200,repeat('a',64),'scratch2_json',12,'2026-12-02T01:00:00Z',2,1,false);
INSERT INTO mirror.observations VALUES
 (1,100,repeat('a',64),'ok','2026-12-02T00:00:00Z','2026-12-01T00:00:00Z'),
 (2,100,repeat('a',64),'ok','2026-12-02T02:00:00Z','2026-12-01T01:00:00Z'),
 (3,100,repeat('b',64),'ok','2026-12-02T03:00:00Z','2026-12-01T03:00:00Z'),
 (4,100,repeat('a',64),'gone','2026-12-02T04:00:00Z','2026-12-01T04:00:00Z'),
 (5,100,repeat('a',64),'error','2026-12-02T05:00:00Z','2026-12-01T05:00:00Z'),
 (6,100,repeat('a',64),'ok','2026-12-02T02:00:00Z','2026-12-01T01:30:00Z');
INSERT INTO mirror.project_metric_history VALUES
 (1,100,'2026-12-02T02:00:00Z',1,10,1,0,0,NULL),
 (2,100,NULL,2,0,2,0,0,NULL);

ALTER TABLE mirror.observations ADD COLUMN run_id uuid;
ALTER TABLE mirror.project_versions ADD COLUMN project_blob_id bigint;
ALTER TABLE mirror.project_metric_history ADD COLUMN valid_from timestamptz;
CREATE TABLE mirror.version_history(history_id bigint PRIMARY KEY,project_id bigint,version_id char(64),
 previous_version_id char(64),observed_at timestamptz,upstream_modified_at timestamptz,reason text,observation_id bigint);
CREATE TABLE mirror.collection_run_results(run_id uuid,project_id bigint,status text,missing_assets jsonb,PRIMARY KEY(run_id,project_id));
CREATE TABLE mirror.blobs(blob_id bigint PRIMARY KEY,byte_size bigint,verification_status text);
CREATE TABLE mirror.assets(md5ext text PRIMARY KEY,blob_id bigint);
CREATE TABLE mirror.project_version_assets(project_id bigint,version_id char(64),md5ext text,status text,PRIMARY KEY(project_id,version_id,md5ext));
INSERT INTO mirror.observations VALUES
 (1001,100,repeat('a',64),'ok','2026-12-02T00:00:00Z','2026-12-01T00:00:00Z','00000000-0000-0000-0000-000000000001'),
 (1002,100,repeat('b',64),'ok','2026-12-02T01:00:00Z','2026-12-01T01:00:00Z','00000000-0000-0000-0000-000000000002'),
 (1003,100,repeat('a',64),'ok','2026-12-02T02:00:00Z','2026-12-01T02:00:00Z','00000000-0000-0000-0000-000000000003');
ALTER TABLE mirror.observations ADD COLUMN metadata_snapshot jsonb, ADD COLUMN thumbnail_blob_id bigint;
INSERT INTO mirror.collection_run_results VALUES
 ('00000000-0000-0000-0000-000000000001',100,'partial','[{"md5ext":"dddddddddddddddddddddddddddddddd.wav","reason":"missing"}]'),
 ('00000000-0000-0000-0000-000000000002',100,'partial','[{"md5ext":"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee.svg","reason":"bad_hash"}]'),
 ('00000000-0000-0000-0000-000000000003',100,'complete','[]');
INSERT INTO mirror.version_history VALUES
 (300,100,repeat('a',64),NULL,'2026-12-02T00:00:00Z','2026-12-01T00:00:00Z','first_seen',1001),
 (200,100,repeat('b',64),repeat('a',64),'2026-12-02T01:00:00Z','2026-12-01T01:00:00Z','content_changed',1002),
 (100,100,repeat('a',64),repeat('b',64),'2026-12-02T02:00:00Z','2026-12-01T02:00:00Z','content_reverted',1003);
INSERT INTO mirror.project_attribute_history VALUES
 (1,100,'2026-12-02T00:00:00Z','2026-12-02T01:00:00Z','First title','Old description','',301),
 (2,100,'2026-12-02T01:00:00Z','2026-12-02T02:00:00Z','Second title',NULL,NULL,302),
 (3,100,'2026-12-02T02:00:00Z',NULL,'Current title',NULL,NULL,303);
DELETE FROM mirror.project_metric_history;
INSERT INTO mirror.project_metric_history VALUES
 (1,100,'2026-12-02T01:00:00Z',1001,0,1,0,0,NULL,'2026-12-02T00:00:00Z'),
 (2,100,'2026-12-02T02:00:00Z',1002,10,2,0,0,NULL,'2026-12-02T01:00:00Z'),
 (3,100,NULL,1003,99,99,0,0,NULL,'2026-12-02T02:00:00Z');
INSERT INTO mirror.blobs VALUES (101,2147483648,'verified'),(102,12,'verified'),
 (201,24,'verified'),(202,10,'verified'),(301,24,'verified'),(302,24,'verified'),(303,24,'verified');
UPDATE mirror.project_versions SET project_blob_id=CASE WHEN version_id=repeat('a',64) THEN 101 ELSE 102 END;
INSERT INTO mirror.assets VALUES (repeat('c',32)||'.png',201),(repeat('d',32)||'.wav',202),(repeat('e',32)||'.svg',NULL);
INSERT INTO mirror.project_version_assets VALUES
 (100,repeat('a',64),repeat('c',32)||'.png','ok'),
 (100,repeat('a',64),repeat('d',32)||'.wav','ok'),
 (100,repeat('b',64),repeat('e',32)||'.svg','bad_hash');
`

func TestHistoryThumbnailUsesTriggerObservation(t *testing.T) {
	reader, tx := historyDatabase(t)
	ctx := t.Context()
	if _, err := tx.ExecContext(ctx, `
		UPDATE mirror.version_history SET observed_at='2026-12-02T02:00:00Z' WHERE history_id=200;
		UPDATE mirror.observations SET observed_at='2026-12-02T02:00:00Z',
			metadata_snapshot='{"title":"Second title"}',thumbnail_blob_id=302 WHERE observation_id=1002;
		UPDATE mirror.observations SET metadata_snapshot='{"title":"Current title"}',thumbnail_blob_id=303 WHERE observation_id=1003;
	`); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ history, blob int64 }{{200, 302}, {100, 303}, {300, 301}} {
		detail, err := reader.GetHistoryEvent(ctx, 100, tc.history)
		if err != nil || detail.Attributes == nil || detail.Attributes.ThumbnailPath != fmt.Sprintf("/api/v1/projects/100/thumbnail?historyId=%d", tc.history) {
			t.Fatalf("history %d: attributes=%+v err=%v", tc.history, detail.Attributes, err)
		}
		ref, err := reader.GetThumbnail(ctx, 100, &tc.history)
		if err != nil || ref.BlobID != tc.blob {
			t.Errorf("history %d: blob=%d, want %d, err=%v", tc.history, ref.BlobID, tc.blob, err)
		}
	}
	if _, err := tx.ExecContext(ctx, "UPDATE mirror.observations SET thumbnail_blob_id=NULL WHERE observation_id=1002"); err != nil {
		t.Fatal(err)
	}
	detail, err := reader.GetHistoryEvent(ctx, 100, 200)
	if err != nil || detail.Attributes == nil || detail.Attributes.ThumbnailPath != "" {
		t.Errorf("history without a thumbnail: attributes=%+v err=%v", detail.Attributes, err)
	}
	historyID := int64(200)
	if _, err := reader.GetThumbnail(ctx, 100, &historyID); !errors.Is(err, ErrThumbnailNotFound) {
		t.Errorf("history without a thumbnail: err=%v", err)
	}
}

func historyDatabase(t *testing.T) (*PostgreSQLReader, *sql.Tx) {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to run PostgreSQL history integration tests")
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
	var clean bool
	if err := tx.QueryRowContext(ctx, "SELECT to_regnamespace('mirror') IS NULL").Scan(&clean); err != nil || !clean {
		t.Fatal("test requires a disposable database without mirror schema")
	}
	if _, err := tx.ExecContext(ctx, historyTestSchema); err != nil {
		t.Fatal(err)
	}
	return &PostgreSQLReader{db: tx}, tx
}

func TestPostgreSQLHistoryQueries(t *testing.T) {
	reader, tx := historyDatabase(t)
	ctx := context.Background()
	if err := reader.CheckHistory(ctx); err != nil {
		t.Fatal(err)
	}
	current, err := reader.GetProject(ctx, 100)
	if err != nil || current.ThumbnailPath != "/api/v1/projects/100/thumbnail" {
		t.Fatal("current project must link to its archived thumbnail")
	}
	events, err := reader.ListProjectVersions(ctx, 100, HistoryFilter{Limit: 10})
	if err != nil || len(events) != 3 || events[0].HistoryID != 100 || events[1].HistoryID != 200 || events[2].HistoryID != 300 || events[0].VersionID != events[2].VersionID || !events[0].ObservedComplete || events[2].ObservedComplete {
		t.Fatalf("A-B-A history must retain three observation-ordered events and original completeness: %+v %v", events, err)
	}
	page, err := reader.ListProjectVersions(ctx, 100, HistoryFilter{BeforeAt: events[0].ObservedAt, BeforeObservationID: events[0].ObservationID, Limit: 1})
	if err != nil || len(page) != 1 || page[0].HistoryID != 200 {
		t.Fatal("history cursor lost position")
	}
	for _, date := range []string{"2026-12-01", "2026-12-03"} {
		items, err := reader.ListProjectVersions(ctx, 100, HistoryFilter{Date: date, Limit: 10})
		if err != nil || len(items) != 0 {
			t.Fatal("UTC day boundaries must exclude adjacent days")
		}
	}
	if items, err := reader.ListProjectVersions(ctx, 100, HistoryFilter{Date: "2026-12-02", Limit: 10}); err != nil || len(items) != 3 {
		t.Fatal("UTC date query omitted an event")
	}
	for _, tc := range []struct {
		rev       string
		historyID int64
		want      error
	}{
		{"", 100, nil}, {"~0", 100, nil}, {"~1", 200, nil}, {"~2", 300, nil}, {"~3", 0, ErrVersionNotFound},
		{"@bbbbbbbb", 200, nil}, {"@" + strings.Repeat("a", 64), 100, nil},
		{"@{2026-12-02T01:00:00Z}", 200, nil}, {"@{2026-12-02T08:30:00+08:00}", 300, nil},
		{"@{2026-12-01T23:59:59Z}", 0, ErrVersionNotFound},
	} {
		t.Run("resolve "+tc.rev, func(t *testing.T) {
			rev, err := parseRevision(tc.rev)
			if err != nil {
				t.Fatal(err)
			}
			result, err := reader.ResolveRevision(ctx, 100, rev)
			if !errors.Is(err, tc.want) || err == nil && result.HistoryID != tc.historyID {
				t.Fatalf("unexpected resolve result %+v %v", result, err)
			}
		})
	}
	old, err := reader.GetHistoryEvent(ctx, 100, 300)
	if err != nil || old.Attributes == nil || old.Attributes.Title == nil || *old.Attributes.Title != "First title" || old.Attributes.Instructions == nil || *old.Attributes.Instructions != "" {
		t.Fatalf("historical attributes must come from the event interval: %+v %v", old, err)
	}
	if old.Metrics == nil || old.Metrics.Views == nil || *old.Metrics.Views != 0 || old.Metrics.Loves == nil || *old.Metrics.Loves != 1 || old.Metrics.Comments != nil || !old.Metrics.ObservedAt.Equal(events[2].ObservedAt) {
		t.Fatal("historical metrics leaked current values or lost zero/unknown")
	}
	if len(old.MissingAssets) != 1 || old.MissingAssets[0].Reason != "missing" || old.Attributes.ThumbnailPath != "/api/v1/projects/100/thumbnail?historyId=300" || old.RunID != "00000000-0000-0000-0000-000000000001" {
		t.Fatal("old run or thumbnail was replaced with current state")
	}
	boundary, err := reader.GetHistoryEvent(ctx, 100, 200)
	if err != nil || *boundary.Attributes.Title != "Second title" || *boundary.Metrics.Loves != 2 {
		t.Fatal("history intervals must be half-open")
	}
	version, err := reader.GetVersion(ctx, 100, strings.Repeat("a", 64))
	if err != nil || version.Version.ByteSize != 2147483648 || len(version.Assets) != 2 || len(version.MissingAssets) != 0 || !version.Version.Complete {
		t.Fatalf("version details or post-repair completeness is incorrect: %+v %v", version, err)
	}
	if !strings.HasPrefix(version.Assets[0].DownloadPath, "/api/v1/projects/100/versions/"+strings.Repeat("a", 64)) || version.Assets[0].ContentType != "image/png" {
		t.Fatal("asset paths must use the resolved full version")
	}
	partial, err := reader.GetVersion(ctx, 100, "bbbbbbbb")
	if err != nil || len(partial.MissingAssets) != 1 || partial.MissingAssets[0].Reason != "bad_hash" || partial.Assets[0].DownloadPath != "" {
		t.Fatal("missing assets must remain listed without download paths")
	}
	historyID := int64(300)
	ref, err := reader.GetThumbnail(ctx, 100, &historyID)
	if err != nil || ref.BlobID != 301 {
		t.Fatal("historical thumbnail must use old attributes")
	}
	ref, err = reader.GetThumbnail(ctx, 100, nil)
	if err != nil || ref.BlobID != 303 {
		t.Fatal("current thumbnail did not use the current interval")
	}
	// 素材对象映射更新不改变已查询的版本公开详情。
	if _, err := tx.ExecContext(ctx, "UPDATE mirror.assets SET blob_id=302 WHERE md5ext=repeat('c',32)||'.png'"); err != nil {
		t.Fatal(err)
	}
	if len(version.Assets) != 2 || version.Assets[0].MD5Ext != strings.Repeat("c", 32)+".png" {
		t.Fatal("version detail changed after database update")
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.project_versions VALUES (100,repeat('a',63)||'c','scratch3_json',1,now(),0,0,true,101)`); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetVersion(ctx, 100, "aaaaaaaa"); !errors.Is(err, ErrAmbiguousVersion) {
		t.Fatal("ambiguous version prefix must return a conflict")
	}
	if _, err := reader.ResolveRevision(ctx, 100, Revision{Prefix: "aaaaaaaa"}); !errors.Is(err, ErrAmbiguousVersion) {
		t.Fatal("revision hash ambiguity must use distinct content versions")
	}
	if _, err := reader.GetVersion(ctx, 100, strings.Repeat("a", 64)); err != nil {
		t.Fatal("a full hash must stay unambiguous")
	}
	// 已归并事件不再存在，但对应内容仍可按 hash 访问。
	if _, err := tx.ExecContext(ctx, "DELETE FROM mirror.version_history WHERE history_id=200"); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetHistoryEvent(ctx, 100, 200); !errors.Is(err, ErrHistoryNotFound) {
		t.Fatal("removed events must not be reconstructed from current state")
	}
	if _, err := reader.GetVersion(ctx, 100, "bbbbbbbb"); err != nil {
		t.Fatal("removing an event must not hide the content")
	}
	for _, id := range []int64{999, 300} {
		_, err := reader.ResolveRevision(ctx, id, Revision{})
		want := ErrVersionNotFound
		if id == 999 {
			want = ErrProjectNotFound
		}
		if !errors.Is(err, want) {
			t.Fatalf("project/version absence confused: %v", err)
		}
	}
	h, err := NewHandler(reader, false)
	if err != nil {
		t.Fatal(err)
	}
	w := request(t, h, "GET", "/api/v1/projects/100/history/300")
	var response api.ProjectHistoryDetailResponse
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &response) != nil || *response.Metrics.Loves != 1 {
		t.Fatalf("real SQL HTTP history failed: %s", w.Body.String())
	}
	w = request(t, h, "GET", "/api/v1/projects/100/versions/"+strings.Repeat("a", 64)+"/raw")
	assertError(t, w, 503, "SERVICE_UNAVAILABLE")
}

func TestPostgreSQLHistoryTieAndAbsentResults(t *testing.T) {
	reader, tx := historyDatabase(t)
	ctx := context.Background()
	// 将两个事件设为相同时间，保证第二排序键控制分页和 ~N。
	if _, err := tx.ExecContext(ctx, "UPDATE mirror.version_history SET observed_at='2026-12-02T02:00:00Z' WHERE history_id=200"); err != nil {
		t.Fatal(err)
	}
	items, err := reader.ListProjectVersions(ctx, 100, HistoryFilter{Limit: 1})
	if err != nil || len(items) != 1 || items[0].HistoryID != 100 {
		t.Fatal("history tie must sort by descending source observation ID, not history ID")
	}
	next, err := reader.ListProjectVersions(ctx, 100, HistoryFilter{BeforeAt: items[0].ObservedAt, BeforeObservationID: items[0].ObservationID, Limit: 1})
	if err != nil || len(next) != 1 || next[0].HistoryID != 200 {
		t.Fatal("same-time history cursor skipped an event")
	}
	resolved, err := reader.ResolveRevision(ctx, 100, Revision{Offset: 1})
	if err != nil || resolved.HistoryID != 200 {
		t.Fatal("~N did not use the same tie ordering as history")
	}
	latest, err := reader.ResolveRevision(ctx, 100, Revision{})
	current, projectErr := reader.GetProject(ctx, 100)
	if err != nil || projectErr != nil || current.CurrentVersion == nil || latest.HistoryID != 100 || latest.VersionID != current.CurrentVersion.VersionID {
		t.Fatal("same-time current revision must agree with the published current source")
	}
	h, err := NewHandler(reader, false)
	if err != nil {
		t.Fatal(err)
	}
	w := request(t, h, "GET", "/api/v1/projects/100/versions?limit=1")
	var first api.ListProjectVersionsResponse
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &first) != nil || len(first.Items) != 1 || first.Items[0].HistoryID != 100 || strings.Contains(w.Body.String(), "observationId") {
		t.Fatal("history HTTP response must expose the event identity without its internal sorting field")
	}
	w = request(t, h, "GET", "/api/v1/projects/100/versions?limit=1&marker="+first.NextMarker)
	var second api.ListProjectVersionsResponse
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &second) != nil || len(second.Items) != 1 || second.Items[0].HistoryID != 200 {
		t.Fatal("history HTTP cursor used history ID instead of observation ID")
	}
	if _, err := reader.ListProjectVersions(ctx, 999, HistoryFilter{Limit: 10}); !errors.Is(err, ErrProjectNotFound) {
		t.Fatal("missing project must not look like an empty history")
	}
	if list, err := reader.ListProjectVersions(ctx, 300, HistoryFilter{Limit: 10}); err != nil || len(list) != 0 {
		t.Fatal("metadata-only project must have an empty history")
	}
	if _, err := reader.GetHistoryEvent(ctx, 200, 300); !errors.Is(err, ErrHistoryNotFound) {
		t.Fatal("history IDs must be scoped to their project")
	}
	if _, err := reader.GetVersion(ctx, 200, "bbbbbbbb"); !errors.Is(err, ErrVersionNotFound) {
		t.Fatal("version hashes must be scoped to their project")
	}
	if _, err := reader.GetThumbnail(ctx, 300, nil); !errors.Is(err, ErrThumbnailNotFound) {
		t.Fatal("no thumbnail must be distinguished from a missing project")
	}
	missing := int64(999)
	if _, err := reader.GetThumbnail(ctx, 100, &missing); !errors.Is(err, ErrHistoryNotFound) {
		t.Fatal("historical thumbnail must preserve missing event errors")
	}
}

func TestPostgreSQLFileLookups(t *testing.T) {
	reader, tx := historyDatabase(t)
	ctx := context.Background()
	source, err := reader.GetVersionSource(ctx, 100, "aaaaaaaa")
	if err != nil || source.VersionID != strings.Repeat("a", 64) || source.File == nil || source.File.BlobID != 101 || source.ByteSize != 2147483648 {
		t.Fatalf("narrow source lookup failed: %+v %v", source, err)
	}
	asset, err := reader.GetVersionAsset(ctx, 100, source.VersionID, strings.Repeat("c", 32)+".png")
	if err != nil || asset.BlobID != 201 || asset.ByteSize != 24 {
		t.Fatalf("narrow asset lookup failed: %+v %v", asset, err)
	}
	for _, tc := range []struct {
		id            int64
		version, name string
		want          error
	}{
		{999, "aaaaaaaa", strings.Repeat("c", 32) + ".png", ErrProjectNotFound},
		{200, "bbbbbbbb", strings.Repeat("c", 32) + ".png", ErrVersionNotFound},
		{100, "aaaaaaaa", strings.Repeat("f", 32) + ".png", ErrAssetNotFound},
		{100, "bbbbbbbb", strings.Repeat("e", 32) + ".svg", ErrAssetNotFound},
	} {
		if _, err := reader.GetVersionAsset(ctx, tc.id, tc.version, tc.name); !errors.Is(err, tc.want) {
			t.Fatalf("expected %v got %v", tc.want, err)
		}
	}
	// 同一次查询固定的引用不受随后数据库映射变更影响。
	if _, err := tx.ExecContext(ctx, `UPDATE mirror.assets SET blob_id=302 WHERE md5ext=repeat('c',32)||'.png'`); err != nil {
		t.Fatal(err)
	}
	if asset.BlobID != 201 {
		t.Fatal("fixed file reference changed")
	}
	updated, err := reader.GetVersionAsset(ctx, 100, source.VersionID, strings.Repeat("c", 32)+".png")
	if err != nil || updated.BlobID != 302 {
		t.Fatal("a new request must resolve the updated file mapping")
	}
	if _, err := tx.ExecContext(ctx, `UPDATE mirror.assets SET blob_id=NULL WHERE md5ext=repeat('c',32)||'.png'`); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetVersionAsset(ctx, 100, source.VersionID, strings.Repeat("c", 32)+".png"); !errors.Is(err, ErrArchivedObjectLost) {
		t.Fatal("registered ok asset with absent object must be a storage error")
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.project_versions VALUES (100,repeat('a',63)||'c','scratch3_json',1,now(),0,0,true,101)`); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetVersionSource(ctx, 100, "aaaaaaaa"); !errors.Is(err, ErrAmbiguousVersion) {
		t.Fatal("source prefix must reject ambiguity")
	}
	if _, err := reader.GetVersionAsset(ctx, 100, "aaaaaaaa", strings.Repeat("d", 32)+".wav"); !errors.Is(err, ErrAmbiguousVersion) {
		t.Fatal("asset prefix must reject ambiguity before lookup")
	}
	// 下载定位完全不依赖完整素材聚合或观察记录。
	if _, err := tx.ExecContext(ctx, `DROP TABLE mirror.observations`); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetVersionAsset(ctx, 100, source.VersionID, strings.Repeat("d", 32)+".wav"); err != nil {
		t.Fatalf("single asset lookup must not read observation history: %v", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE mirror.project_version_assets; DROP TABLE mirror.assets`); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetVersionSource(ctx, 100, source.VersionID); err != nil {
		t.Fatalf("raw/304 must not load the asset manifest or observation history: %v", err)
	}
}

func TestPostgreSQLVersionDetailProjection(t *testing.T) {
	reader, tx := historyDatabase(t)
	ctx := context.Background()
	// 页面详情不读取源码对象引用或整份对象映射，文件接口独立定位。
	if _, err := tx.ExecContext(ctx, `ALTER TABLE mirror.project_versions DROP COLUMN project_blob_id;
 ALTER TABLE mirror.blobs DROP COLUMN verification_status`); err != nil {
		t.Fatal(err)
	}
	detail, err := reader.GetVersion(ctx, 100, "aaaaaaaa")
	if err != nil || len(detail.Assets) != 2 || detail.Assets[0].ByteSize == nil || *detail.Assets[0].ByteSize != 24 || len(detail.MissingAssets) != 0 {
		t.Fatalf("version detail lost its asset list: %+v %v", detail, err)
	}
	var exists bool
	var count int64
	var raw []byte
	if err := tx.QueryRowContext(ctx, versionDetailSQL, 100, "aaaaaaaa").Scan(&exists, &count, &raw); err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if !exists || count != 1 || len(fields) != 3 || fields["projectId"] == nil || fields["version"] == nil || fields["assets"] == nil {
		t.Fatalf("SQL must only transfer the public detail projection: %s", raw)
	}
	h, err := NewHandler(reader, false)
	if err != nil {
		t.Fatal(err)
	}
	w := request(t, h, "GET", "/api/v1/projects/100/versions/aaaaaaaa")
	if w.Code != 200 || strings.Contains(w.Body.String(), "blobId") || strings.Contains(w.Body.String(), `"files"`) || strings.Contains(w.Body.String(), `"source"`) {
		t.Fatalf("version HTTP response exposed unused object maps: %s", w.Body.String())
	}
}

func TestPostgreSQLSuccessfulVersionObservationIndex(t *testing.T) {
	reader, tx := historyDatabase(t)
	ctx := context.Background()
	if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.observations(observation_id,project_id,version_id,result,observed_at,upstream_modified_at)
 SELECT 10000+i,100,CASE WHEN i%2=0 THEN repeat('b',64) ELSE repeat('a',64) END,
 CASE WHEN i%2=0 THEN 'ok' ELSE 'error' END,'2026-12-03T00:00:00Z'::timestamptz+i*interval '1 hour',NULL
 FROM generate_series(1,12000) i;
 ANALYZE mirror.observations;`); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	if err := tx.QueryRowContext(ctx, `EXPLAIN (ANALYZE,FORMAT JSON)
 SELECT upstream_modified_at FROM mirror.observations
 WHERE project_id=100 AND version_id=$1::char(64) AND result='ok'
 ORDER BY observed_at DESC,observation_id DESC LIMIT 1`, strings.Repeat("a", 64)).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var explain []struct{ Plan map[string]any }
	if err := json.Unmarshal(raw, &explain); err != nil {
		t.Fatal(err)
	}
	var usesIndex func(map[string]any) bool
	usesIndex = func(plan map[string]any) bool {
		if plan["Index Name"] == "observations_project_version_ok_idx" {
			return true
		}
		children, _ := plan["Plans"].([]any)
		for _, child := range children {
			if next, ok := child.(map[string]any); ok && usesIndex(next) {
				return true
			}
		}
		return false
	}
	if len(explain) != 1 || !usesIndex(explain[0].Plan) {
		t.Fatalf("old-version observation lookup did not use the partial index: %s", raw)
	}
	version, err := reader.GetVersion(ctx, 100, strings.Repeat("a", 64))
	if err != nil || version.Version.SourceModifiedAt == nil || !version.Version.SourceModifiedAt.Equal(time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC)) {
		t.Fatal("indexed lookup must retain latest successful observation semantics")
	}
}
