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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) != 2 {
		fmt.Fprintln(stderr, "usage: rescratch-backfill-asset <kodo-object-key> <local-file>")
		return 2
	}
	db, err := sql.Open("postgres", "")
	if err != nil {
		fmt.Fprintln(stderr, "invalid PostgreSQL connection configuration")
		return 1
	}
	defer db.Close()
	if err := backfill(ctx, db, args[0], args[1], stdout); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func backfill(ctx context.Context, db *sql.DB, key, path string, stdout io.Writer) error {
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

	// 核对同一物理对象的全部素材引用，再统一回填空摘要。
	var count int64
	var status string
	err = db.QueryRowContext(ctx, `
WITH source AS (
    SELECT blob_id FROM mirror.blobs
    WHERE object_key = $1 AND blob_kind = 'asset' AND hash_algorithm = 'md5'
      AND storage_encoding = 'identity' AND content_hash = $2 AND byte_size = $3
    FOR UPDATE
), checked AS (
    SELECT CASE
        WHEN count(a.blob_id) = 0 THEN 'no_assets'
        WHEN bool_or(a.asset_id <> $2) THEN 'wrong_asset'
        WHEN bool_or(a.content_sha256 <> $4) THEN 'digest_conflict'
        ELSE 'ok'
    END AS status
    FROM source LEFT JOIN mirror.assets AS a USING (blob_id)
    GROUP BY source.blob_id
), updated AS (
    UPDATE mirror.assets AS a SET content_sha256 = $4
    FROM source, checked
    WHERE a.blob_id = source.blob_id AND a.content_sha256 IS NULL
      AND checked.status = 'ok'
    RETURNING 1
)
SELECT coalesce((SELECT status FROM checked), 'no_blob'), (SELECT count(*) FROM updated)`,
		key, md5Digest, size, sha256Digest).Scan(&status, &count)
	if err != nil {
		return errors.New("could not update asset digests in PostgreSQL")
	}
	switch status {
	case "no_blob":
		return errors.New("no matching asset object: check the key, MD5, and size")
	case "no_assets":
		return errors.New("no assets reference this object")
	case "wrong_asset":
		return errors.New("an asset's MD5 does not match the object")
	case "digest_conflict":
		return errors.New("an asset already has a different SHA-256")
	}
	if count == 0 {
		fmt.Fprintln(stdout, "Asset digests already up to date")
		return nil
	}
	fmt.Fprintf(stdout, "Updated %d asset rows\n", count)
	return nil
}
