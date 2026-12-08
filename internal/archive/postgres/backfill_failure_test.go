package postgres

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestBackfillStorageFailures(t *testing.T) {
	db := testpostgres.NewThrough(t, "../../../migrations", "015_collection_results_cursor.sql")
	dir := t.TempDir()
	objects, err := OpenLocalObjects(NewSnapshots(db), dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	local := objects.backend
	for _, key := range []string{"source", "asset"} {
		if err := os.WriteFile(filepath.Join(dir, key), []byte(key), 0600); err != nil {
			t.Fatal(err)
		}
	}
	_, err = db.Exec(`INSERT INTO mirror.blobs(blob_kind,hash_algorithm,content_hash,object_key,byte_size,first_seen_at,last_seen_at)
 VALUES ('project','sha256',encode(sha256('source'::bytea),'hex'),'source',6,now(),now()),
        ('asset','md5',md5('asset'),'asset',5,now(),now());
 INSERT INTO mirror.projects(project_id,status_since,first_seen_at,last_observed_at) VALUES(65,now(),now(),now());
 INSERT INTO mirror.project_versions(project_id,version_id,format,byte_size,project_blob_id,first_seen_at,asset_count,complete)
 SELECT 65,content_hash,'scratch3_json',byte_size,blob_id,now(),1,true FROM mirror.blobs WHERE object_key='source';
 INSERT INTO mirror.assets(md5ext,asset_id,data_format,blob_id,first_seen_at,last_seen_at)
 SELECT content_hash||'.png',content_hash,'png',blob_id,now(),now() FROM mirror.blobs WHERE object_key='asset';
 INSERT INTO mirror.project_version_assets(project_id,version_id,md5ext,status,first_seen_at)
 SELECT project_id,version_id,md5ext,'ok',now() FROM mirror.project_versions CROSS JOIN mirror.assets`)
	if err != nil {
		t.Fatal(err)
	}
	tempErr := errors.New("object storage temporarily unavailable")
	for _, tc := range []struct {
		name, key           string
		openErr, errorAtEnd error
	}{
		{"interrupted source", "source", nil, tempErr},
		{"timed out after source registration", "asset", context.DeadlineExceeded, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects.backend = downloadBackend{objectBackend: local, openObject: func(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
				if tc.key != key {
					return local.Open(ctx, key, size)
				}
				if tc.openErr != nil {
					return nil, tc.openErr
				}
				return io.NopCloser(io.MultiReader(strings.NewReader("so"), iotest.ErrReader(tc.errorAtEnd))), nil
			}}
			defer func() { objects.backend = local }()
			got, err := objects.Backfill(t.Context(), false)
			if err == nil || !(errors.Is(err, tempErr) || errors.Is(err, context.DeadlineExceeded)) || got != (BackfillStats{}) {
				t.Fatalf("storage failure: %+v, %v", got, err)
			}
			var intact bool
			err = db.QueryRow(`SELECT NOT EXISTS(SELECT 1 FROM mirror.repositories)
 AND NOT EXISTS(SELECT 1 FROM mirror.project_versions WHERE commit_id IS NOT NULL OR NOT complete)
 AND NOT EXISTS(SELECT 1 FROM mirror.blobs WHERE storage_sha256 IS NOT NULL OR verification_status<>'verified')`).Scan(&intact)
			if err != nil || !intact {
				t.Fatalf("partial project committed or healthy bytes marked lost: %v %v", intact, err)
			}
		})
	}
	t.Run("short object", func(t *testing.T) {
		// The transport promises five bytes at open but reaches EOF after two.
		objects.backend = downloadBackend{objectBackend: local, openObject: func(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
			if key == "asset" {
				return io.NopCloser(bytes.NewReader([]byte("as"))), nil
			}
			return local.Open(ctx, key, size)
		}}
		defer func() { objects.backend = local }()
		got, err := objects.Backfill(t.Context(), true)
		if err != nil || got != (BackfillStats{Commits: 1, Mappings: 1, BadHash: 1}) {
			t.Fatalf("short asset: %+v, %v", got, err)
		}
	})
	t.Run("unsupported encoding", func(t *testing.T) {
		if _, err := db.Exec(`UPDATE mirror.blobs SET storage_encoding='zstd' WHERE object_key='source'`); err != nil {
			t.Fatal(err)
		}
		if _, err := objects.Backfill(t.Context(), false); err == nil || !strings.Contains(err.Error(), "unsupported storage encoding") {
			t.Fatalf("encoded bytes accepted: %v", err)
		}
		if _, err := db.Exec(`UPDATE mirror.blobs SET storage_encoding='identity' WHERE object_key='source'`); err != nil {
			t.Fatal(err)
		}
	})
	got, err := objects.Backfill(t.Context(), false)
	if err != nil || got != (BackfillStats{Commits: 1, Mappings: 2}) {
		t.Fatalf("retry with healthy storage: %+v, %v", got, err)
	}
	t.Run("version references a different size", func(t *testing.T) {
		if _, err := db.Exec(`UPDATE mirror.project_versions SET byte_size=7`); err != nil {
			t.Fatal(err)
		}
		got, err := objects.Backfill(t.Context(), false)
		if err != nil || got != (BackfillStats{Commits: 1, BadHash: 1}) {
			t.Fatalf("invalid recorded size: %+v %v", got, err)
		}
		var marked bool
		if err := db.QueryRow(`SELECT NOT v.complete AND v.incomplete_reason='bad_hash' AND b.verification_status='verified'
 FROM mirror.project_versions v JOIN mirror.blobs b ON b.blob_id=v.project_blob_id`).Scan(&marked); err != nil || !marked {
			t.Fatalf("incorrect source status: %v %v", marked, err)
		}
	})
}
