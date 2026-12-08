package web

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/goplus/rescratch/internal/gitserver/catalog/read"
	_ "github.com/lib/pq"
)

const queryTestData = `
SET LOCAL TIME ZONE 'UTC';
INSERT INTO mirror.projects (project_id,title,status,current_version_id,status_since,first_seen_at,last_observed_at,remix_parent_id) VALUES
 (100,'Alpha 100%_ game','active',repeat('a',64),now(),'2026-12-02T00:00:00Z','2026-12-02T02:00:00Z',9999),
 (200,'alpha partial','gone',repeat('a',64),'2026-12-02T01:00:00Z','2026-12-02T01:00:00Z','2026-12-02T01:00:00Z',NULL),
 (300,NULL,'error',NULL,'2026-12-02T00:00:00Z','2026-12-02T00:00:00Z','2026-12-02T00:00:00Z',NULL);
UPDATE mirror.projects SET description = 'Project details', instructions = '',
 author_username = 'author-100', remix_root_id = 8888,
 created_at = '2026-12-01T00:00:00Z', shared_at = '2026-12-01T01:00:00Z'
 WHERE project_id = 100;
INSERT INTO mirror.blobs (blob_kind,hash_algorithm,content_hash,object_key,byte_size,first_seen_at,last_seen_at) VALUES
 ('project','sha256',repeat('a',64),'project/a',2147483648,now(),now()),
 ('project','sha256',repeat('b',64),'project/b',12,now(),now());
INSERT INTO mirror.repositories(repo_id) VALUES ('scratch-100'),('scratch-200');
UPDATE mirror.projects SET repo_id='scratch-'||project_id WHERE project_id IN (100,200);
INSERT INTO mirror.repository_commits(repo_id,commit_id,operation_id,mode,tree_digest,files)
 SELECT r, v, v, 'detached', repeat(v,64), jsonb_build_array(jsonb_build_object('path','project.json','sha256',repeat(v,64),'size',n))
 FROM (VALUES ('scratch-100','a',2147483648),('scratch-100','b',12),('scratch-200','a',12)) AS versions(r,v,n);
INSERT INTO mirror.project_versions
 (project_id,version_id,format,byte_size,project_blob_id,first_seen_at,asset_count,missing_asset_count,complete,repo_id,commit_id) VALUES
 (100,repeat('a',64),'scratch3_json',2147483648,1,'2026-12-02T00:00:00Z',2,0,true,'scratch-100','a'),
 (100,repeat('b',64),'scratch3_json',12,2,'2026-12-02T01:00:00Z',2,1,false,'scratch-100','b'),
 (200,repeat('a',64),'scratch2_json',12,1,'2026-12-02T01:00:00Z',2,1,false,'scratch-200','a');
INSERT INTO mirror.collection_runs (run_id,config_path,config_sha256,configured_project_count,status,started_at,requested_rps,worker_count)
SELECT md5(n::text)::uuid,'fixture',repeat('a',64),1,'succeeded',now(),1,1 FROM generate_series(1,6) n;
INSERT INTO mirror.observations (run_id,project_id,version_id,result,observed_at,upstream_modified_at) VALUES
 (md5('1')::uuid,100,repeat('a',64),'ok','2026-12-02T00:00:00Z','2026-12-01T00:00:00Z'),
 (md5('2')::uuid,100,repeat('a',64),'ok','2026-12-02T02:00:00Z','2026-12-01T01:00:00Z'),
 (md5('3')::uuid,100,repeat('b',64),'ok','2026-12-02T03:00:00Z','2026-12-01T03:00:00Z'),
 (md5('4')::uuid,100,repeat('a',64),'gone','2026-12-02T04:00:00Z','2026-12-01T04:00:00Z'),
 (md5('5')::uuid,100,repeat('a',64),'error','2026-12-02T05:00:00Z','2026-12-01T05:00:00Z'),
 (md5('6')::uuid,100,repeat('a',64),'ok','2026-12-02T02:00:00Z','2026-12-01T01:30:00Z');
INSERT INTO mirror.project_metric_history
 (project_id,valid_from,valid_to,source_observation_id,views,loves,favorites,remixes,comments) VALUES
 (100,'2026-12-02T00:00:00Z','2026-12-02T02:00:00Z',1,10,1,0,0,NULL),
 (100,'2026-12-02T02:00:00Z',NULL,2,0,2,0,0,NULL);
`

func TestPostgreSQLProjectQueries(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a disposable PostgreSQL database for integration tests")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("invalid test database configuration")
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal("test database connection failed")
	}
	defer tx.Rollback()
	migrations, err := filepath.Glob("../../../migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range migrations {
		migration, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, string(migration)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	if _, err := tx.ExecContext(ctx, queryTestData); err != nil {
		t.Fatal(err)
	}
	reader := readerInTx(t, tx)
	if err := reader.Check(ctx); err != nil {
		t.Fatal(err)
	}
	project, err := reader.GetProject(ctx, 100)
	if err != nil {
		t.Fatal(err)
	}
	if project.CurrentVersion == nil || project.CurrentVersion.ByteSize != 2147483648 || project.CurrentVersion.Format != "scratch3_json" || !project.CurrentVersion.Complete {
		t.Fatalf("current version is incorrect: %+v", project.CurrentVersion)
	}
	if project.Metrics == nil || project.Metrics.Views == nil || *project.Metrics.Views != 0 || project.Metrics.Comments != nil || project.Metrics.ObservedAt.Hour() != 2 {
		t.Fatalf("current metrics and unknown values are incorrect: %+v", project.Metrics)
	}
	wantModified := time.Date(2026, 12, 1, 1, 30, 0, 0, time.UTC)
	if project.CurrentVersion.SourceModifiedAt == nil || !project.CurrentVersion.SourceModifiedAt.Equal(wantModified) {
		t.Fatal("source modified must use the latest successful observation for the current version, breaking ties by ID")
	}
	if project.Description == nil || *project.Description != "Project details" || project.Instructions == nil || *project.Instructions != "" || project.AuthorUsername == nil || *project.AuthorUsername != "author-100" {
		t.Fatal("detail fields or known empty strings were lost")
	}
	if project.RemixParentID == nil || *project.RemixParentID != 9999 || project.RemixRootID == nil || *project.RemixRootID != 8888 || project.CreatedAt == nil || project.SharedAt == nil {
		t.Fatal("unmirrored remix IDs or detail timestamps were lost")
	}
	if _, err := reader.GetProject(ctx, 999); !errors.Is(err, ErrProjectNotFound) {
		t.Fatal("missing project must be distinguished from database error")
	}
	metadataOnly, err := reader.GetProject(ctx, 300)
	if err != nil || metadataOnly.CurrentVersion != nil || metadataOnly.Metrics != nil || metadataOnly.Title != nil {
		t.Fatal("metadata-only NULL values must remain unknown")
	}
	afterProject200 := time.Date(2026, 12, 2, 1, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		filter ProjectFilter
		ids    []int64
	}{
		{name: "ascending", filter: ProjectFilter{Limit: 10}, ids: []int64{100, 200, 300}},
		{name: "case insensitive", filter: ProjectFilter{Query: "ALPHA", Limit: 10}, ids: []int64{100, 200}},
		{name: "exact id", filter: ProjectFilter{Query: "300", Limit: 10}, ids: []int64{300}},
		{name: "literal wildcard", filter: ProjectFilter{Query: "%_", Limit: 10}, ids: []int64{100}},
		{name: "status and cursor", filter: ProjectFilter{Status: "gone", AfterID: 100, Limit: 10}, ids: []int64{200}},
		{name: "after known observation", filter: ProjectFilter{Sort: "observed", AfterID: 100, AfterObserved: project.LastObservedAt, Limit: 10}, ids: []int64{200, 300}},
		{name: "complete only", filter: ProjectFilter{Source: "complete", Limit: 10}, ids: []int64{100}},
		{name: "observed metadata only", filter: ProjectFilter{Sort: "observed", Source: "unarchived", AfterID: 200, AfterObserved: &afterProject200, Limit: 10}, ids: []int64{300}},
		{name: "page limit", filter: ProjectFilter{AfterID: 100, Limit: 1}, ids: []int64{200}},
		{name: "SQL injection is text", filter: ProjectFilter{Query: "' OR true --", Limit: 10}, ids: []int64{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			items, err := reader.ListProjects(ctx, tc.filter)
			if err != nil || len(items) != len(tc.ids) {
				t.Fatalf("unexpected query results: %v, %v", items, err)
			}
			for i, id := range tc.ids {
				if items[i].ProjectID != id {
					t.Fatalf("expected project %d, got %d", id, items[i].ProjectID)
				}
				if id == 100 {
					if items[i].VersionCount != 2 {
						t.Fatal("A-B-A must count two distinct content versions")
					}
					if !reflect.DeepEqual(items[i].CurrentVersion, project.CurrentVersion) || !reflect.DeepEqual(items[i].AuthorUsername, project.AuthorUsername) || !reflect.DeepEqual(items[i].LastObservedAt, project.LastObservedAt) {
						t.Fatal("list and detail disagree on the current project summary")
					}
				}
				if id == 300 && (items[i].CurrentVersion != nil || items[i].Title != nil || items[i].VersionCount != 0) {
					t.Fatal("list must preserve unknown fields and zero version count for metadata-only projects")
				}
			}
		})
	}
	// 依次查出时间相同的 200、400，再按观察时间倒序查出 100、300。
	if _, err := tx.ExecContext(ctx, `UPDATE mirror.projects SET last_observed_at = '2026-12-03' WHERE project_id = 200;
INSERT INTO mirror.projects(project_id,status,status_since,first_seen_at,last_observed_at)
VALUES (400,'active','2026-12-03','2026-12-03','2026-12-03')`); err != nil {
		t.Fatal(err)
	}
	filter := ProjectFilter{Sort: "observed", Limit: 1}
	for _, want := range []int64{200, 400, 100, 300} {
		items, err := reader.ListProjects(ctx, filter)
		if err != nil || len(items) != 1 || items[0].ProjectID != want {
			t.Fatalf("expected %d after %d, got %+v (%v)", want, filter.AfterID, items, err)
		}
		filter.AfterID = items[0].ProjectID
		filter.AfterObserved = items[0].LastObservedAt
	}
	// 真实查询适配也能通过相同 HTTP handler 返回消费 DTO。
	h, err := NewHandler(reader, false)
	if err != nil {
		t.Fatal(err)
	}
	w := request(t, h, "GET", "/api/v1/projects/100")
	if w.Code != 200 || !json.Valid(w.Body.Bytes()) {
		t.Fatalf("PostgreSQL HTTP integration failed: %s", w.Body.String())
	}
	cancelled, stop := context.WithCancel(context.Background())
	stop()
	if _, err := reader.ListProjects(cancelled, ProjectFilter{Limit: 1}); err == nil {
		t.Fatal("cancelled query was not cancelled")
	}
	if _, err := read.New(nil); err == nil {
		t.Fatal("nil database must fail construction")
	}
}
