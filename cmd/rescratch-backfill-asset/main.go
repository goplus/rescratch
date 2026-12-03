package main

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"

	_ "github.com/lib/pq"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: rescratch-backfill-asset <kodo-object-key> <local-file>")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	db, err := sql.Open("postgres", "")
	if err != nil {
		fmt.Fprintln(os.Stderr, "invalid PostgreSQL connection configuration")
		os.Exit(1)
	}
	defer db.Close()
	if err := backfill(ctx, db, os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func backfill(ctx context.Context, db *sql.DB, key, path string) error {
	file, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open downloaded object: %w", err)
	}
	defer file.Close()

	// 一次读取同时核对旧索引使用的 MD5 和长度，并计算待回填的 SHA-256。
	md5sum, sha256sum := md5.New(), sha256.New()
	size, err := io.Copy(io.MultiWriter(md5sum, sha256sum), file)
	if err != nil {
		return fmt.Errorf("read downloaded object: %w", err)
	}
	md5Digest := hex.EncodeToString(md5sum.Sum(nil))
	sha256Digest := hex.EncodeToString(sha256sum.Sum(nil))

	// 同一个物理对象可被多个素材文件名引用。已有摘要冲突时，跳过整组回填。
	var count int64
	err = db.QueryRowContext(ctx, `
WITH source AS (
    SELECT blob_id FROM mirror.blobs
    WHERE object_key = $1 AND blob_kind = 'asset' AND hash_algorithm = 'md5'
      AND storage_encoding = 'identity' AND content_hash = $2 AND byte_size = $3
    FOR UPDATE
), updated AS (
    UPDATE mirror.assets AS a SET content_sha256 = $4
    FROM source
    WHERE a.blob_id = source.blob_id AND a.content_sha256 IS NULL
      AND NOT EXISTS (
          SELECT 1 FROM mirror.assets
          WHERE blob_id = source.blob_id AND content_sha256 <> $4
      )
    RETURNING 1
)
SELECT count(*) FROM updated`, key, md5Digest, size, sha256Digest).Scan(&count)
	if err != nil {
		return errors.New("could not update asset digests in PostgreSQL")
	}
	if count == 0 {
		return errors.New("no asset rows updated: check the object key, content, and existing digests")
	}
	fmt.Printf("Updated %d asset rows\n", count)
	return nil
}
