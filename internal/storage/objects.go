package storage

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"regexp"
	"slices"

	"github.com/google/uuid"

	"github.com/goplus/rescratch/model"
)

var (
	ErrObjectNotFound = errors.New("object not found")
	ErrFileNotFound   = errors.New("file not found")
	ErrHashMismatch   = errors.New("object length or digest mismatch")
	ErrUnavailable    = errors.New("archived object unavailable")
	md5Pattern        = regexp.MustCompile(`^[a-f0-9]{32}$`)
)

type Objects struct {
	snapshots *Snapshots
	root      *os.Root
}

func OpenLocalObjects(snapshots *Snapshots, dir string) (*Objects, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &Objects{snapshots: snapshots, root: root}, nil
}

func (s *Objects) Close() error { return s.root.Close() }

type ObjectQuery struct {
	Algorithm model.HashAlgorithm `json:"algorithm"`
	Digest    string              `json:"digest"`
}

type AvailableObject struct {
	ObjectQuery
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

type ObjectCheck struct {
	Available []AvailableObject `json:"available"`
	Missing   []ObjectQuery     `json:"missing"`
}

func (q ObjectQuery) valid() bool {
	return (q.Algorithm == model.HashAlgorithmMD5 && md5Pattern.MatchString(q.Digest)) ||
		(q.Algorithm == model.HashAlgorithmSHA256 && sha256Pattern.MatchString(q.Digest))
}

func (s *Objects) Check(ctx context.Context, repoID string, queries []ObjectQuery, canRead func(string) bool) (ObjectCheck, error) {
	result := ObjectCheck{Available: []AvailableObject{}, Missing: []ObjectQuery{}}
	if queries == nil {
		return ObjectCheck{}, ErrInvalidArgument
	}
	for _, query := range queries {
		if !query.valid() {
			return ObjectCheck{}, ErrInvalidArgument
		}
	}
	if _, err := s.snapshots.MainHead(ctx, repoID); err != nil {
		return ObjectCheck{}, err
	}
	for _, query := range queries {
		candidate, err := s.reuse(ctx, repoID, query, canRead)
		if err != nil {
			return ObjectCheck{}, err
		}
		if candidate != nil {
			result.Available = append(result.Available, *candidate)
		} else {
			result.Missing = append(result.Missing, query)
		}
	}
	return result, nil
}

func (s *Objects) reuse(ctx context.Context, repoID string, query ObjectQuery, canRead func(string) bool) (*AvailableObject, error) {
	db := s.snapshots.db
	rows, err := db.QueryContext(ctx, `
SELECT object.repo_id, object.sha256, blob.blob_id, blob.object_key, blob.byte_size
FROM mirror.repository_objects AS object
JOIN mirror.blobs AS blob USING (blob_id)
WHERE blob.verification_status = 'verified' AND blob.storage_encoding = 'identity'
  AND (($1 = 'sha256' AND object.sha256 = $2)
    OR ($1 = 'md5' AND blob.blob_kind = 'asset' AND blob.hash_algorithm = 'md5' AND blob.content_hash = $2))
ORDER BY (object.repo_id = $3) DESC, object.repo_id, object.sha256`, query.Algorithm, query.Digest, repoID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var origin, key string
		var blobID int64
		candidate := AvailableObject{ObjectQuery: query}
		if err := rows.Scan(&origin, &candidate.SHA256, &blobID, &key, &candidate.Size); err != nil {
			return nil, err
		}
		if origin != repoID && !canRead(origin) {
			continue
		}
		file, err := s.open(key, candidate.Size)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		file.Close()
		if origin == repoID {
			return &candidate, rows.Close()
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		// 已有目标引用优先，避免协商时改写旧快照所依赖的对象映射。
		_, err = db.ExecContext(ctx, `
INSERT INTO mirror.repository_objects (repo_id, sha256, blob_id) VALUES ($1, $2, $3)
ON CONFLICT (repo_id, sha256) DO NOTHING`, repoID, candidate.SHA256, blobID)
		if err != nil {
			return nil, err
		}
		object, size, err := s.OpenObject(ctx, repoID, candidate.SHA256)
		if err != nil {
			return nil, err
		}
		object.Close()
		candidate.Size = size
		return &candidate, nil
	}
	return nil, rows.Err()
}

func (s *Objects) Upload(ctx context.Context, repoID, digest, md5Digest string, size int64, body io.Reader) (bool, error) {
	if !sha256Pattern.MatchString(digest) || (md5Digest != "" && !md5Pattern.MatchString(md5Digest)) || size < 0 {
		return false, ErrInvalidArgument
	}
	if _, err := s.snapshots.MainHead(ctx, repoID); err != nil {
		return false, err
	}
	temp := ".upload-" + uuid.NewString()
	file, err := s.root.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return false, err
	}
	defer s.root.Remove(temp)
	sha, md := sha256.New(), md5.New()
	written, copyErr := io.Copy(io.MultiWriter(file, sha, md), io.LimitReader(body, size))
	if copyErr != nil {
		file.Close()
		if errors.Is(copyErr, io.ErrUnexpectedEOF) {
			return false, ErrHashMismatch
		}
		return false, copyErr
	}
	var extra [1]byte
	_, endErr := io.ReadFull(body, extra[:])
	if written != size || endErr != io.EOF ||
		digest != hex.EncodeToString(sha.Sum(nil)) ||
		(md5Digest != "" && md5Digest != hex.EncodeToString(md.Sum(nil))) {
		file.Close()
		return false, ErrHashMismatch
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(syncErr, closeErr); err != nil {
		return false, err
	}
	return s.install(ctx, repoID, digest, md5Digest, temp, size)
}

func (s *Objects) install(ctx context.Context, repoID, digest, md5Digest, temp string, size int64) (bool, error) {
	kind, algorithm, hash := model.BlobKindRepository, model.HashAlgorithmSHA256, digest
	if md5Digest != "" {
		kind, algorithm, hash = model.BlobKindAsset, model.HashAlgorithmMD5, md5Digest
	}
	key := path.Join(string(kind), hash[:2], hash)
	tx, err := s.snapshots.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	// 与快照提交共用仓库行锁。首次登记物理对象时，由 blobs 唯一键处理跨仓库竞争。
	if _, err := tx.ExecContext(ctx, `SELECT repo_id FROM mirror.repositories WHERE repo_id = $1 FOR UPDATE`, repoID); err != nil {
		return false, err
	}
	var blobID int64
	var encoding string
	err = tx.QueryRowContext(ctx, `
SELECT blob.blob_id, blob.object_key, blob.storage_encoding
FROM mirror.repository_objects AS object JOIN mirror.blobs AS blob USING (blob_id)
WHERE object.repo_id = $1 AND object.sha256 = $2`, repoID, digest).Scan(&blobID, &key, &encoding)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		blobID, key, err = indexBlob(ctx, tx, kind, algorithm, hash, key, digest, size)
		if err != nil {
			return false, err
		}
	case err != nil:
		return false, err
	case encoding != "identity":
		return false, ErrUnavailable
	}
	if err := s.root.MkdirAll(path.Dir(key), 0700); err != nil {
		return false, err
	}
	if err := s.root.Rename(temp, key); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE mirror.blobs SET verification_status = 'verified', last_seen_at = now(), last_verified_at = now()
WHERE blob_id = $1`, blobID); err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, `
INSERT INTO mirror.repository_objects (repo_id, sha256, blob_id) VALUES ($1, $2, $3)
ON CONFLICT (repo_id, sha256) DO NOTHING`, repoID, digest, blobID)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return count == 1, tx.Commit()
}

func indexBlob(ctx context.Context, tx *sql.Tx, kind model.BlobKind, algorithm model.HashAlgorithm, hash, key, digest string, size int64) (int64, string, error) {
	var blobID, indexedSize int64
	var indexedEncoding string
	err := tx.QueryRowContext(ctx, `
INSERT INTO mirror.blobs (blob_kind, hash_algorithm, content_hash, object_key, byte_size, first_seen_at, last_seen_at, last_verified_at)
VALUES ($1, $2, $3, $4, $5, now(), now(), now())
ON CONFLICT (blob_kind, hash_algorithm, content_hash) DO NOTHING
RETURNING blob_id`, kind, algorithm, hash, key, size).Scan(&blobID)
	if errors.Is(err, sql.ErrNoRows) {
		err = tx.QueryRowContext(ctx, `
SELECT blob_id, object_key, byte_size, storage_encoding FROM mirror.blobs
WHERE blob_kind = $1 AND hash_algorithm = $2 AND content_hash = $3 FOR UPDATE`,
			kind, algorithm, hash).Scan(&blobID, &key, &indexedSize, &indexedEncoding)
		if err != nil {
			return 0, "", err
		}
		if indexedEncoding != "identity" {
			return 0, "", ErrUnavailable
		}
		if indexedSize != size {
			return 0, "", ErrHashMismatch
		}
		if algorithm == model.HashAlgorithmMD5 {
			// 已登记的 MD5 物理键只能用同一 SHA-256 的字节修复。
			var known, mismatch bool
			err = tx.QueryRowContext(ctx, `
SELECT count(*) > 0, COALESCE(bool_or(sha256 <> $2), false)
FROM (
    SELECT sha256 FROM mirror.repository_objects WHERE blob_id = $1
    UNION ALL
    SELECT content_sha256::text FROM mirror.assets WHERE blob_id = $1 AND content_sha256 IS NOT NULL
) AS digests`, blobID, digest).Scan(&known, &mismatch)
			if err != nil {
				return 0, "", err
			}
			if mismatch {
				return 0, "", ErrHashMismatch
			}
			if !known {
				return 0, "", ErrUnavailable
			}
		}
	} else if err != nil {
		return 0, "", err
	}
	return blobID, key, nil
}

func (s *Objects) OpenObject(ctx context.Context, repoID, digest string) (io.ReadCloser, int64, error) {
	if !identifierPattern.MatchString(repoID) || !sha256Pattern.MatchString(digest) {
		return nil, 0, ErrInvalidArgument
	}
	var key, encoding, status *string
	var size *int64
	err := s.snapshots.db.QueryRowContext(ctx, `
SELECT blob.object_key, blob.byte_size, blob.storage_encoding, blob.verification_status
FROM mirror.repositories AS repo
LEFT JOIN mirror.repository_objects AS object ON object.repo_id = repo.repo_id AND object.sha256 = $2
LEFT JOIN mirror.blobs AS blob USING (blob_id)
WHERE repo.repo_id = $1`, repoID, digest).Scan(&key, &size, &encoding, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, ErrRepoNotFound
	}
	if err != nil {
		return nil, 0, err
	}
	if key == nil {
		return nil, 0, ErrObjectNotFound
	}
	if *encoding != "identity" || *status != "verified" {
		return nil, 0, ErrUnavailable
	}
	file, err := s.open(*key, *size)
	if err != nil {
		return nil, 0, ErrUnavailable
	}
	return file, *size, nil
}

func (s *Objects) OpenFile(ctx context.Context, repoID, commitID, filename string) (io.ReadCloser, int64, error) {
	if !validPath(filename) {
		return nil, 0, ErrInvalidArgument
	}
	files, err := s.snapshots.ListFiles(ctx, repoID, commitID)
	if err != nil {
		return nil, 0, err
	}
	index, found := slices.BinarySearchFunc(files, filename, func(file model.RepositoryFile, name string) int {
		if file.Path < name {
			return -1
		}
		if file.Path > name {
			return 1
		}
		return 0
	})
	if !found {
		return nil, 0, ErrFileNotFound
	}
	return s.OpenObject(ctx, repoID, files[index].SHA256)
}

func (s *Objects) open(key string, size int64) (*os.File, error) {
	file, err := s.root.Open(key)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != size {
		file.Close()
		return nil, ErrUnavailable
	}
	return file, nil
}
