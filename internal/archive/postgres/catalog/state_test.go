package catalog

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
)

type attachmentRepository struct {
	Repository
	batchSizes []int
}

func (*attachmentRepository) HeadInTx(context.Context, *sql.Tx, string, bool) (*string, error) {
	return nil, storage.ErrRepoNotFound
}

func (r *attachmentRepository) VerifiedObjectsByID(_ context.Context, _ *sql.Tx, _ string, ids []int64) (map[int64]archiveapi.Object, error) {
	r.batchSizes = append(r.batchSizes, len(ids))
	found := map[int64]archiveapi.Object{}
	for _, id := range ids {
		switch id {
		case 1:
			found[id] = archiveapi.Object{SHA256: strings.Repeat("1", 64), Size: 5}
		case 3:
			found[id] = archiveapi.Object{SHA256: strings.Repeat("3", 64), Size: 8}
		}
	}
	return found, nil
}

func TestStateReadsLatestVerifiedAttachmentsWithoutStorageTables(t *testing.T) {
	db := testpostgres.NewThrough(t, "../../../../migrations", "015_collection_results_cursor.sql")
	// Seed a legacy version with both snapshot identifiers NULL. Many observations
	// share a timestamp so the fallback must page by observation ID as well.
	_, err := db.Exec(`INSERT INTO mirror.blobs(blob_id,blob_kind,hash_algorithm,content_hash,object_key,byte_size,first_seen_at,last_seen_at)
 OVERRIDING SYSTEM VALUE SELECT n,'repository','sha256',repeat(n::text,64),n::text,1,now(),now() FROM generate_series(1,3) n;
 INSERT INTO mirror.projects(project_id,status_since,first_seen_at,last_observed_at,current_version_id)
 VALUES (7,now(),now(),now(),repeat('a',64));
 INSERT INTO mirror.project_versions(project_id,version_id,format,byte_size,project_blob_id,first_seen_at)
 VALUES(7,repeat('a',64),'scratch3_json',1,1,now());`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`INSERT INTO mirror.observations(project_id,observed_at,result,version_id,upstream_modified_at,thumbnail_blob_id,metadata_blob_id)
 SELECT 7,'2026-01-01','ok',repeat('a',64),'2026-01-01 00:00:00Z'::timestamptz+n*interval '1 second',
 CASE WHEN n=1 THEN 1 ELSE 2 END,CASE WHEN n=$1 THEN 3 END FROM generate_series(1,$1::int) n ORDER BY n`, attachmentPageSize+1)
	if err != nil {
		t.Fatal(err)
	}

	// An actual Catalog-only reader cannot join, inspect or lock repository tables.
	db.SetMaxOpenConns(1)
	role := "catalog_reader_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err = db.Exec("CREATE ROLE " + role); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := db.Exec("RESET ROLE; DROP OWNED BY " + role + "; DROP ROLE " + role); err != nil {
			t.Error(err)
		}
	})
	if _, err = db.Exec("GRANT USAGE ON SCHEMA mirror TO " + role + "; GRANT SELECT ON mirror.projects,mirror.project_versions,mirror.observations TO " + role + "; SET ROLE " + role); err != nil {
		t.Fatal(err)
	}
	repo := &attachmentRepository{}
	state, err := New(db, repo).ProjectState(t.Context(), 7)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Exists || state.Current != nil || state.Thumbnail == nil || state.Thumbnail.SHA256 != strings.Repeat("1", 64) ||
		state.RawMetadata == nil || state.RawMetadata.SHA256 != strings.Repeat("3", 64) ||
		state.ThumbnailModified == nil || !state.ThumbnailModified.Equal(time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC)) {
		t.Fatalf("unexpected legacy state or attachment fallback: %+v", state)
	}
	if len(repo.batchSizes) != 3 || repo.batchSizes[0] != attachmentPageSize || repo.batchSizes[1] != 1 || repo.batchSizes[2] != 1 {
		t.Fatalf("attachment lookup batches: %v", repo.batchSizes)
	}
}
