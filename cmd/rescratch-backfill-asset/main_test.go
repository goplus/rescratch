package main

import (
	"bytes"
	"context"
	"database/sql"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
)

func TestBackfillAssetGroup(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	testURL, err := url.Parse(dsn)
	if err != nil {
		t.Fatal("invalid test database URL")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("invalid test database configuration")
	}
	defer admin.Close()
	name := "backfill_" + uuid.NewString()[:8]
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec("DROP DATABASE " + name); err != nil {
			t.Error(err)
		}
	}()
	testURL.Path = "/" + name
	db, err := sql.Open("postgres", testURL.String())
	if err != nil {
		t.Fatal("invalid isolated database configuration")
	}
	defer db.Close()
	migration, err := os.ReadFile("../../migrations/001_mirror.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(string(migration)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
INSERT INTO mirror.blobs (blob_kind,hash_algorithm,content_hash,object_key,byte_size,first_seen_at,last_seen_at)
VALUES ('asset','md5',md5('abc'),'asset/90/test',3,now(),now());
INSERT INTO mirror.assets (md5ext,asset_id,data_format,blob_id,first_seen_at,last_seen_at)
VALUES (md5('abc')||'.svg',md5('abc'),'svg',1,now(),now()),
       (md5('abc')||'.png',md5('abc'),'png',1,now(),now()),
       (md5('xyz')||'.svg',md5('xyz'),'svg',1,now(),now());`); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "object")
	if err := os.WriteFile(file, []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	const key = "asset/90/test"
	t.Run("rejects the entire group on a wrong blob link", func(t *testing.T) {
		if err := backfill(ctx, db, key, file, io.Discard); err == nil {
			t.Error("backfill accepted an asset linked to the wrong object")
		}
		var count int
		if err := db.QueryRow("SELECT count(*) FROM mirror.assets WHERE content_sha256 IS NOT NULL").Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Fatalf("updated %d rows despite the wrong link", count)
		}
	})
	if _, err := db.Exec("DELETE FROM mirror.assets WHERE asset_id = md5('xyz')"); err != nil {
		t.Fatal(err)
	}
	t.Run("rejects different bytes of the same size", func(t *testing.T) {
		wrongFile := filepath.Join(t.TempDir(), "wrong-object")
		if err := os.WriteFile(wrongFile, []byte("xyz"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := backfill(ctx, db, key, wrongFile, io.Discard); err == nil || err.Error() != "no matching asset object: check the key, MD5, and size" {
			t.Fatalf("expected an object mismatch, got %v", err)
		}
		var count int
		if err := db.QueryRow("SELECT count(*) FROM mirror.assets WHERE content_sha256 IS NOT NULL").Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 0 {
			t.Fatalf("updated %d rows despite the object mismatch", count)
		}
	})
	t.Run("preserves both rows on a conflicting digest", func(t *testing.T) {
		if _, err := db.Exec(`UPDATE mirror.assets SET content_sha256 = repeat('f', 64) WHERE data_format = 'svg'`); err != nil {
			t.Fatal(err)
		}
		if err := backfill(ctx, db, key, file, io.Discard); err == nil || err.Error() != "an asset already has a different SHA-256" {
			t.Fatalf("expected a conflicting digest error, got %v", err)
		}
		var count int
		if err := db.QueryRow(`SELECT count(*) FROM mirror.assets
WHERE (data_format = 'svg' AND content_sha256 = repeat('f', 64))
   OR (data_format = 'png' AND content_sha256 IS NULL)`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 2 {
			t.Fatalf("preserved %d rows after the digest conflict, want 2", count)
		}
	})
	if _, err := db.Exec("UPDATE mirror.assets SET content_sha256 = NULL WHERE data_format = 'svg'"); err != nil {
		t.Fatal(err)
	}
	password, _ := testURL.User.Password()
	t.Setenv("PGHOST", testURL.Hostname())
	t.Setenv("PGPORT", testURL.Port())
	t.Setenv("PGUSER", testURL.User.Username())
	t.Setenv("PGPASSWORD", password)
	t.Setenv("PGDATABASE", name)
	t.Setenv("PGSSLMODE", testURL.Query().Get("sslmode"))
	args := []string{key, file}
	t.Run("CLI fills both matching rows and succeeds on retry", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		if code := run(ctx, args, &stdout, &stderr); code != 0 || stdout.String() != "Updated 2 asset rows\n" || stderr.Len() != 0 {
			t.Fatalf("CLI returned %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
		}
		var count int
		if err := db.QueryRow(`SELECT count(*) FROM mirror.assets
WHERE content_sha256 = 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad'`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 2 {
			t.Fatalf("filled %d rows, want 2", count)
		}
		stdout.Reset()
		if code := run(ctx, args, &stdout, &stderr); code != 0 || stdout.String() != "Asset digests already up to date\n" || stderr.Len() != 0 {
			t.Fatalf("CLI retry returned %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
		}
	})
	t.Run("CLI rejects an object with no asset references", func(t *testing.T) {
		if _, err := db.Exec("DELETE FROM mirror.assets WHERE blob_id = 1"); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		if code := run(ctx, args, &stdout, &stderr); code != 1 || stdout.Len() != 0 || stderr.String() != "no assets reference this object\n" {
			t.Fatalf("CLI returned %d, stdout %q, stderr %q", code, stdout.String(), stderr.String())
		}
	})
}
