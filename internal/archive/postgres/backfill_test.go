package postgres

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestBackfillLegacyArchive(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.NewThrough(t, "../../../migrations", "015_collection_results_cursor.sql")
	dir := t.TempDir()
	snapshots := NewSnapshots(db)
	objects, err := OpenLocalObjects(snapshots, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	source, picture := []byte("{\"targets\":[]}\n"), []byte("old picture")
	version := fmt.Sprintf("%x", sha256.Sum256(source))
	md := fmt.Sprintf("%x", md5.Sum(picture))
	sha := fmt.Sprintf("%x", sha256.Sum256(picture))
	put := func(kind, algo, digest string, data []byte) int64 {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, kind), data, 0600); err != nil {
			t.Fatal(err)
		}
		var id int64
		if err := db.QueryRowContext(ctx, `INSERT INTO mirror.blobs(blob_kind,hash_algorithm,content_hash,object_key,byte_size,first_seen_at,last_seen_at)
 VALUES($1,$2,$3,$1,$4,now(),now()) RETURNING blob_id`, kind, algo, digest, len(data)).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	src := put("project", "sha256", version, source)
	asset := put("asset", "md5", md, picture)
	// Different legacy rows for the same bytes must resolve to one scoped mapping.
	thumb := put("thumbnail", "sha256", sha, picture)
	meta := put("raw_metadata", "sha256", version, source)
	exec(`INSERT INTO mirror.assets(md5ext,asset_id,data_format,blob_id,first_seen_at,last_seen_at)
 VALUES($1||'.png',$1,'png',$2,now(),now())`, md, asset)
	for _, id := range []int{7, 8} {
		exec(`INSERT INTO mirror.projects(project_id,status_since,first_seen_at,last_observed_at) VALUES($1,now(),now(),now())`, id)
		exec(`INSERT INTO mirror.project_versions(project_id,version_id,format,byte_size,project_blob_id,first_seen_at,asset_count,complete)
 VALUES($1,$2,'scratch3_json',$3,$4,now(),1,true)`, id, version, len(source), src)
		exec(`INSERT INTO mirror.project_version_assets(project_id,version_id,md5ext,status,first_seen_at) VALUES($1,$2,$3||'.png','ok',now())`, id, version, md)
		exec(`INSERT INTO mirror.observations(project_id,version_id,result,observed_at,thumbnail_blob_id,metadata_blob_id)
 VALUES($1,$2,'ok',now(),$3,$4)`, id, version, thumb, meta)
	}
	_, err = snapshots.CreateRepository(ctx, "scratch-8")
	if err != nil {
		t.Fatal(err)
	}
	head, _, err := snapshots.Commit(ctx, "scratch-8", "keep-main", SnapshotRequest{Mode: archivebase.CommitModeMain, Files: []archive.File{}})
	if err != nil {
		t.Fatal(err)
	}
	run := func(dry bool, want BackfillStats) {
		t.Helper()
		got, err := objects.Backfill(ctx, dry)
		if err != nil || got != want {
			t.Fatalf("dry=%v stats=%+v want=%+v err=%v", dry, got, want, err)
		}
	}
	newObjects := BackfillStats{Commits: 2, Mappings: 4}
	run(true, newObjects)
	var pending int
	if err := db.QueryRow(`SELECT count(*) FROM mirror.project_versions WHERE commit_id IS NULL`).Scan(&pending); err != nil || pending != 2 {
		t.Fatalf("preview changed versions: %d, %v", pending, err)
	}
	run(false, newObjects)
	run(false, BackfillStats{})
	var commit string
	if err := db.QueryRow(`SELECT v.commit_id FROM mirror.project_versions v JOIN mirror.repository_commits c USING(repo_id,commit_id)
 JOIN mirror.repositories r USING(repo_id) WHERE v.project_id=7 AND r.main_commit_id=v.commit_id AND c.operation_id=$1 AND c.mode='detached'`, "legacy-backfill:"+version).Scan(&commit); err != nil {
		t.Fatal(err)
	}
	if got, err := snapshots.MainHead(ctx, "scratch-8"); err != nil || got == nil || *got != head.CommitID {
		t.Fatalf("existing main moved: %v, %v", got, err)
	}
	var identity string
	if err := db.QueryRow(`SELECT content_sha256 FROM mirror.assets WHERE md5ext=$1`, md+".png").Scan(&identity); err != nil || identity != sha {
		t.Fatalf("MD5 conversion: %q %v", identity, err)
	}
	for _, read := range []func() (io.ReadCloser, int64, error){
		func() (io.ReadCloser, int64, error) { return objects.OpenObject(ctx, "scratch-8", sha) },
		func() (io.ReadCloser, int64, error) { return objects.OpenFile(ctx, "scratch-7", commit, md+".png") },
	} {
		body, size, err := read()
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(body)
		body.Close()
		if err != nil || size != int64(len(picture)) || !bytes.Equal(got, picture) {
			t.Fatalf("read %q: %v", got, err)
		}
	}
	var unknown int
	if err := db.QueryRow(`SELECT count(*) FROM mirror.observations WHERE missing_assets IS NULL AND files_complete IS NULL
 AND thumbnail_blob_id=$1 AND metadata_blob_id=$2`, asset, src).Scan(&unknown); err != nil || unknown != 2 {
		t.Fatalf("observation facts or attachment mappings changed: %d %v", unknown, err)
	}
	migration, err := os.ReadFile("../../../migrations/016_repository_file_reads.sql")
	if err != nil {
		t.Fatal(err)
	}
	exec(string(migration))
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec(`DELETE FROM mirror.repository_objects WHERE repo_id='scratch-7' AND sha256=$1`, sha); err != nil {
		t.Fatal(err)
	}
	if _, err = tx.Exec(string(migration)); err == nil || !strings.Contains(err.Error(), "attachments without a mapping") {
		t.Fatalf("missing attachment in one repository passed guard: %v", err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	assetPath := filepath.Join(dir, "asset")
	if err = os.Remove(assetPath); err != nil {
		t.Fatal(err)
	}
	run(false, BackfillStats{Commits: 2, Lost: 2})
	assertVersion := func(status string, missing int, complete bool) {
		t.Helper()
		var count int
		err := db.QueryRow(`SELECT count(*) FROM mirror.project_versions v JOIN mirror.project_version_assets va USING(project_id,version_id)
 JOIN mirror.repository_commits c ON (c.repo_id,c.commit_id)=(v.repo_id,v.commit_id)
 WHERE va.status=$1 AND v.missing_asset_count=$2 AND v.complete=$3 AND jsonb_array_length(c.files)=2-$2`, status, missing, complete).Scan(&count)
		if err != nil || count != 2 {
			t.Fatalf("%s snapshots: %d %v", status, count, err)
		}
	}
	assertVersion("lost", 1, false)
	if err = os.WriteFile(assetPath, bytes.Repeat([]byte{'x'}, len(picture)), 0600); err != nil {
		t.Fatal(err)
	}
	run(false, BackfillStats{BadHash: 2})
	assertVersion("bad_hash", 1, false)
	if err = os.WriteFile(assetPath, picture, 0600); err != nil {
		t.Fatal(err)
	}
	run(false, BackfillStats{})
	assertVersion("ok", 0, true)
	var current sql.NullString
	if err = db.QueryRow(`SELECT commit_id FROM mirror.project_versions WHERE project_id=7`).Scan(&current); err != nil || !current.Valid || current.String != commit {
		t.Fatalf("repaired snapshot: %v %v", current, err)
	}
	srcPath := filepath.Join(dir, "project")
	if err := os.Remove(srcPath); err != nil {
		t.Fatal(err)
	}
	run(false, BackfillStats{Commits: 2, Lost: 2})
	if err := db.QueryRow(`SELECT count(*) FROM mirror.project_versions v JOIN mirror.repository_commits c USING(repo_id,commit_id)
 WHERE v.incomplete_reason='lost' AND NOT v.complete AND v.missing_asset_count=0
 AND NOT c.files @> '[{"path":"project.json"}]' AND jsonb_array_length(c.files)=1`).Scan(&pending); err != nil || pending != 2 {
		t.Fatalf("source loss was not recorded for both versions: %d %v", pending, err)
	}
	if err := os.WriteFile(srcPath, source, 0600); err != nil {
		t.Fatal(err)
	}
	run(false, BackfillStats{})
	if err := db.QueryRow(`SELECT count(*) FROM mirror.project_versions WHERE complete AND incomplete_reason IS NULL`).Scan(&pending); err != nil || pending != 2 {
		t.Fatalf("stale source loss after repair: %d %v", pending, err)
	}

	// A preexisting Sync commit can reference the same MD5 asset. Filling the
	// catalog digest must leave both published commit references intact.
	for _, id := range []int{7, 8} {
		repo := fmt.Sprintf("scratch-%d", id)
		current, err := snapshots.MainHead(ctx, repo)
		if err != nil {
			t.Fatal(err)
		}
		files, err := snapshots.ListFiles(ctx, "scratch-7", commit)
		if err != nil {
			t.Fatal(err)
		}
		published, _, err := snapshots.Commit(ctx, repo, "sync-publication", SnapshotRequest{Mode: archivebase.CommitModeMain, ParentCommitID: current, Files: files})
		if err != nil {
			t.Fatal(err)
		}
		exec(`UPDATE mirror.project_versions SET commit_id=$1 WHERE project_id=$2`, published.CommitID, id)
	}
	exec(`UPDATE mirror.assets SET content_sha256=NULL`)
	run(false, BackfillStats{})
	if err := db.QueryRow(`SELECT content_sha256 FROM mirror.assets WHERE md5ext=$1`, md+".png").Scan(&identity); err != nil || identity != sha {
		t.Fatalf("published asset digest: %q %v", identity, err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM mirror.project_versions JOIN mirror.repository_commits USING(repo_id,commit_id) WHERE operation_id='sync-publication'`).Scan(&pending); err != nil || pending != 2 {
		t.Fatalf("published snapshots changed: %d %v", pending, err)
	}
}

func TestBackfillMissingAttachmentCanBeRetried(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.NewThrough(t, "../../../migrations", "015_collection_results_cursor.sql")
	dir := t.TempDir()
	objects, err := OpenLocalObjects(NewSnapshots(db), dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	raw := []byte("{}")
	sha := fmt.Sprintf("%x", sha256.Sum256(raw))
	var id int64
	if err = db.QueryRow(`INSERT INTO mirror.blobs(blob_kind,hash_algorithm,content_hash,object_key,byte_size,first_seen_at,last_seen_at)
 VALUES('raw_metadata','sha256',$1,'meta',2,now(),now()) RETURNING blob_id`, sha).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`INSERT INTO mirror.projects(project_id,status_since,first_seen_at,last_observed_at) VALUES(9,now(),now(),now())`); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`INSERT INTO mirror.observations(project_id,result,observed_at,metadata_blob_id) VALUES(9,'error',now(),$1)`, id); err != nil {
		t.Fatal(err)
	}
	migration, err := os.ReadFile("../../../migrations/016_repository_file_reads.sql")
	if err != nil {
		t.Fatal(err)
	}
	got, err := objects.Backfill(ctx, false)
	if err != nil || got != (BackfillStats{Lost: 1}) {
		t.Fatalf("missing attachment: %+v %v", got, err)
	}
	if _, err = db.Exec(string(migration)); err == nil || !strings.Contains(err.Error(), "attachments without a mapping") {
		t.Fatalf("guard with missing attachment: %v", err)
	}
	if err = os.WriteFile(filepath.Join(dir, "meta"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	got, err = objects.Backfill(ctx, false)
	if err != nil || got != (BackfillStats{Mappings: 1}) {
		t.Fatalf("restored attachment: %+v %v", got, err)
	}
	// A later observation has a healthy copy of the same bytes after the mapped file disappears.
	if err = os.Rename(filepath.Join(dir, "meta"), filepath.Join(dir, "healthy")); err != nil {
		t.Fatal(err)
	}
	var healthy int64
	if err = db.QueryRow(`INSERT INTO mirror.blobs(blob_kind,hash_algorithm,content_hash,object_key,byte_size,first_seen_at,last_seen_at)
 VALUES('thumbnail','sha256',$1,'healthy',2,now(),now()) RETURNING blob_id`, sha).Scan(&healthy); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`INSERT INTO mirror.observations(project_id,result,observed_at,thumbnail_blob_id) VALUES(9,'error',now(),$1)`, healthy); err != nil {
		t.Fatal(err)
	}
	got, err = objects.Backfill(ctx, false)
	if err != nil || got.Mappings != 1 {
		t.Fatalf("replace missing copy: %+v %v", got, err)
	}
	var mapped, linked int64
	var digest string
	if err = db.QueryRow(`SELECT r.blob_id,o.metadata_blob_id,d.digest FROM mirror.repository_objects r JOIN mirror.blob_digests d USING(blob_id)
 JOIN mirror.observations o ON o.metadata_blob_id IS NOT NULL WHERE r.sha256=$1 AND d.algorithm='md5'`, sha).Scan(&mapped, &linked, &digest); err != nil || mapped != healthy || linked != healthy || digest != fmt.Sprintf("%x", md5.Sum(raw)) {
		t.Fatalf("mapping=%d attachment=%d md5=%s err=%v", mapped, linked, digest, err)
	}
	if _, err = db.Exec(string(migration)); err != nil {
		t.Fatal(err)
	}
}
