package main

import (
	"context"
	"database/sql"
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
		if err := backfill(ctx, db, key, file); err == nil {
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
	if _, err := db.Exec(`DELETE FROM mirror.assets WHERE asset_id = md5('xyz');
UPDATE mirror.assets SET content_sha256 = NULL`); err != nil {
		t.Fatal(err)
	}
	t.Run("fills both matching rows and succeeds on retry", func(t *testing.T) {
		if err := backfill(ctx, db, key, file); err != nil {
			t.Fatal(err)
		}
		var count int
		if err := db.QueryRow(`SELECT count(*) FROM mirror.assets
WHERE content_sha256 = 'ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad'`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 2 {
			t.Fatalf("filled %d rows, want 2", count)
		}
		if err := backfill(ctx, db, key, file); err != nil {
			t.Fatal(err)
		}
	})
}
