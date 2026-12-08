package postgres

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/repository"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/lib/pq"
)

var (
	ErrObjectNotFound   = archive.ErrObjectAbsent
	ErrFileNotFound     = archive.ErrFileAbsent
	ErrHashMismatch     = archive.ErrHashMismatch
	ErrUnavailable      = archive.ErrUnavailable
	ErrObjectUnverified = archive.ErrObjectUnverified
	errObjectSize       = archive.ErrObjectSize
	errObjectDigest     = errors.New("archived object digest mismatch")
	md5Pattern          = regexp.MustCompile(`^[a-f0-9]{32}$`)
)

type Objects struct {
	snapshots *Snapshots
	backend   objectBackend
}

type objectBackend = archive.Backend

func NewObjects(snapshots *Snapshots, backend archive.Backend) *Objects {
	return &Objects{snapshots: snapshots, backend: backend}
}
func (s *Objects) Snapshots() *Snapshots { return s.snapshots }
func (s *Objects) CheckScoped(ctx context.Context, repoID string, queries []ObjectQuery, repos []string, prefix string) (ObjectCheck, error) {
	return s.checkScoped(ctx, repoID, queries, repos, prefix)
}
func ValidMD5(value string) bool { return md5Pattern.MatchString(value) }

func (s *Objects) Close() error { return s.backend.Close() }

type ObjectQuery = repository.ObjectQuery
type AvailableObject = repository.AvailableObject
type ObjectCheck = repository.ObjectCheckResponse

const maxCheckObjects = 256

func validObjectQuery(q ObjectQuery) bool {
	return (q.Algorithm == archiveapi.HashAlgorithmMD5 && md5Pattern.MatchString(q.Digest)) ||
		(q.Algorithm == archiveapi.HashAlgorithmSHA256 && sha256Pattern.MatchString(q.Digest))
}

func (s *Objects) Check(ctx context.Context, repoID string, queries []ObjectQuery, readableRepos []string) (ObjectCheck, error) {
	return s.checkScoped(ctx, repoID, queries, readableRepos, "")
}

func (s *Objects) checkScoped(ctx context.Context, repoID string, queries []ObjectQuery, readableRepos []string, numericRepoPrefix string) (ObjectCheck, error) {
	result := ObjectCheck{Available: []AvailableObject{}, Missing: []ObjectQuery{}}
	if queries == nil || len(queries) > maxCheckObjects {
		return ObjectCheck{}, ErrInvalidArgument
	}
	for _, query := range queries {
		if !validObjectQuery(query) {
			return ObjectCheck{}, ErrInvalidArgument
		}
	}
	if _, err := s.snapshots.MainHead(ctx, repoID); err != nil {
		return ObjectCheck{}, err
	}
	// PostgreSQL substring 返回匹配的编号，未开启范围时用布尔开关显式关闭。
	var numberedRegex string
	if numericRepoPrefix != "" {
		numberedRegex = "^" + regexp.QuoteMeta(numericRepoPrefix) + "([1-9][0-9]{0,18})$"
	}
	numberedEnabled := numberedRegex != ""
	for _, query := range queries {
		candidate, err := s.reuse(ctx, repoID, query, readableRepos, numberedEnabled, numberedRegex)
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

type indexedObject struct {
	id         int64
	key        string
	size       int64
	verifiedAt sql.NullTime
}

// 两条查询共用参数：$1 摘要、$2 目标仓库、$3 可读仓库、$4 是否允许编号仓库、$5 编号仓库正则。
const reuseSelect = `
SELECT repo_id, sha256, blob_id, object_key, byte_size, last_verified_at
FROM (
    SELECT DISTINCT ON (blob.blob_id)
           object.repo_id, object.sha256, blob.blob_id, blob.object_key, blob.byte_size, blob.last_verified_at`

const reuseScopeAndOrder = `
      AND (object.repo_id = $2 OR object.repo_id = ANY($3::text[])
           OR ($4::boolean AND (substring(object.repo_id FROM $5::text))::numeric <= 9223372036854775807))
    ORDER BY blob.blob_id, (object.repo_id = $2) DESC, object.repo_id, object.sha256
) AS candidates
ORDER BY (repo_id = $2) DESC, repo_id, sha256, blob_id`

// SHA-256 可直接定位仓库对象。
const reuseSHA256SQL = reuseSelect + `
    FROM mirror.repository_objects AS object
    JOIN mirror.blobs AS blob USING (blob_id)
    WHERE blob.verification_status = 'verified' AND blob.storage_encoding = 'identity'
      AND object.sha256 = $1` + reuseScopeAndOrder

// MD5 分别从两处摘要记录取得候选 blob_id，再查仓库引用，避免跨表 OR 导致整表扫描（#75）。
const reuseMD5SQL = reuseSelect + `
    FROM (
        SELECT blob_id FROM mirror.blobs
        WHERE blob_kind = 'asset' AND hash_algorithm = 'md5' AND content_hash = $1
        UNION
        SELECT blob_id FROM mirror.blob_digests WHERE algorithm = 'md5' AND digest = $1
    ) AS candidate
    JOIN mirror.blobs AS blob USING (blob_id)
    JOIN mirror.repository_objects AS object USING (blob_id)
    WHERE blob.verification_status = 'verified' AND blob.storage_encoding = 'identity'` + reuseScopeAndOrder

func reuseStatement(algorithm archiveapi.HashAlgorithm) (string, error) {
	switch algorithm {
	case archiveapi.HashAlgorithmSHA256:
		return reuseSHA256SQL, nil
	case archiveapi.HashAlgorithmMD5:
		return reuseMD5SQL, nil
	default:
		return "", ErrInvalidArgument
	}
}

func (s *Objects) reuse(ctx context.Context, repoID string, query ObjectQuery, readableRepos []string, numberedEnabled bool, numberedRegex string) (*AvailableObject, error) {
	statement, err := reuseStatement(query.Algorithm)
	if err != nil {
		return nil, err
	}
	db := s.snapshots.db
	rows, err := db.QueryContext(ctx, statement, query.Digest, repoID, pq.Array(readableRepos), numberedEnabled, numberedRegex)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type reuseCandidate struct {
		AvailableObject
		indexedObject
		origin string
	}
	var candidates []reuseCandidate
	for rows.Next() {
		var candidate reuseCandidate
		if err := rows.Scan(&candidate.origin, &candidate.SHA256, &candidate.id, &candidate.key, &candidate.size, &candidate.verifiedAt); err != nil {
			return nil, err
		}
		candidate.ObjectQuery = query
		candidate.Size = candidate.size
		candidates = append(candidates, candidate)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if query.Algorithm == archiveapi.HashAlgorithmMD5 {
		for _, candidate := range candidates {
			if candidate.SHA256 != candidates[0].SHA256 {
				return nil, nil
			}
		}
	}
	for _, candidate := range candidates {
		available, err := s.checkIndexedObject(ctx, candidate.indexedObject)
		if err != nil {
			return nil, err
		}
		if !available {
			continue
		}
		if candidate.origin == repoID {
			return &candidate.AvailableObject, nil
		}
		// 已有目标引用优先，避免协商时改写旧快照所依赖的对象映射。
		result, err := db.ExecContext(ctx, `
INSERT INTO mirror.repository_objects (repo_id, sha256, blob_id) VALUES ($1, $2, $3)
ON CONFLICT (repo_id, sha256) DO NOTHING`, repoID, candidate.SHA256, candidate.id)
		if err != nil {
			return nil, err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return nil, err
		}
		if count == 1 {
			return &candidate.AvailableObject, nil
		}
		var target indexedObject
		err = db.QueryRowContext(ctx, `
SELECT blob.blob_id, blob.object_key, blob.byte_size, blob.last_verified_at
FROM mirror.repository_objects AS object JOIN mirror.blobs AS blob USING (blob_id)
WHERE object.repo_id = $1 AND object.sha256 = $2
  AND blob.verification_status = 'verified' AND blob.storage_encoding = 'identity'
  AND ($3 <> 'md5' OR (blob.blob_kind='asset' AND blob.hash_algorithm='md5' AND blob.content_hash=$4)
       OR EXISTS (SELECT 1 FROM mirror.blob_digests d WHERE d.blob_id=blob.blob_id AND d.algorithm='md5' AND d.digest=$4))`,
			repoID, candidate.SHA256, query.Algorithm, query.Digest).Scan(&target.id, &target.key, &target.size, &target.verifiedAt)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return nil, err
		}
		available, err = s.checkIndexedObject(ctx, target)
		if err != nil {
			return nil, err
		}
		if available {
			candidate.Size = target.size
			return &candidate.AvailableObject, nil
		}
	}
	return nil, nil
}

func (s *Objects) checkIndexedObject(ctx context.Context, object indexedObject) (bool, error) {
	err := s.backend.Check(ctx, object.key, object.size)
	if err == nil {
		return true, nil
	}
	return false, s.recordObjectFailure(ctx, object, err)
}

func (s *Objects) recordObjectFailure(ctx context.Context, object indexedObject, cause error) error {
	var status string
	switch {
	case errors.Is(cause, fs.ErrNotExist):
		status = "missing"
	case errors.Is(cause, errObjectSize), errors.Is(cause, errObjectDigest):
		status = "bad_hash"
	default:
		return cause
	}
	// 读取或协商期间若已有补传发布，旧结果不能覆盖新的验证状态。
	_, err := s.snapshots.db.ExecContext(ctx, `
UPDATE mirror.blobs SET verification_status = $2
WHERE blob_id = $1 AND verification_status = 'verified'
  AND last_verified_at IS NOT DISTINCT FROM $3::timestamptz`, object.id, status, object.verifiedAt)
	return err
}

func (s *Objects) Upload(ctx context.Context, repoID, digest, md5Digest string, size int64, body io.Reader) (bool, error) {
	if !sha256Pattern.MatchString(digest) || (md5Digest != "" && !md5Pattern.MatchString(md5Digest)) || size < 0 {
		return false, ErrInvalidArgument
	}
	if _, err := s.snapshots.MainHead(ctx, repoID); err != nil {
		return false, err
	}
	file, cleanup, err := s.backend.Stage()
	if err != nil {
		return false, err
	}
	defer cleanup()
	sha := sha256.New()
	writers := []io.Writer{file, sha}
	var md hash.Hash
	if md5Digest != "" {
		md = md5.New()
		writers = append(writers, md)
	}
	written, copyErr := io.Copy(io.MultiWriter(writers...), io.LimitReader(body, size))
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
		(md != nil && md5Digest != hex.EncodeToString(md.Sum(nil))) {
		file.Close()
		return false, ErrHashMismatch
	}
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(syncErr, closeErr); err != nil {
		return false, err
	}
	finalize, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	return s.install(finalize, repoID, digest, md5Digest, file.Name(), size)
}

func (s *Objects) install(ctx context.Context, repoID, digest, md5Digest, temp string, size int64) (bool, error) {
	blobID, key, alreadyVerified, err := s.reserveBlob(ctx, repoID, digest, size)
	if err != nil {
		return false, err
	}
	if alreadyVerified {
		err := s.verifyStoredObject(ctx, key, digest, size)
		switch {
		case err == nil:
			var verified bool
			if err := s.snapshots.db.QueryRowContext(ctx, `
SELECT verification_status = 'verified' FROM mirror.blobs WHERE blob_id = $1`, blobID).Scan(&verified); err != nil {
				return false, err
			}
			if verified {
				if md5Digest != "" {
					_, err = s.snapshots.db.ExecContext(ctx, `INSERT INTO mirror.blob_digests (blob_id,algorithm,digest,verified_at) VALUES ($1,'md5',$2,now()) ON CONFLICT DO NOTHING`, blobID, md5Digest)
				}
				return false, err
			}
		case errors.Is(err, fs.ErrNotExist), errors.Is(err, errObjectSize), errors.Is(err, errObjectDigest):
			// 已确认原对象不可用，按原键覆盖。
		default:
			return false, err
		}
	}
	// 锁释放后才上传。已预留的物理键允许用相同字节重试。
	if err := s.backend.Put(ctx, key, temp); err != nil {
		return false, err
	}
	return s.publishBlob(ctx, repoID, digest, blobID, md5Digest)
}

func (s *Objects) verifyStoredObject(ctx context.Context, key, digest string, size int64) error {
	body, err := s.backend.Open(ctx, key, size)
	if err != nil {
		return err
	}
	defer body.Close()
	sha := sha256.New()
	written, err := io.Copy(sha, io.LimitReader(body, size))
	if err != nil {
		return err
	}
	if written != size {
		return errObjectSize
	}
	var extra [1]byte
	_, err = io.ReadFull(body, extra[:])
	switch err {
	case nil:
		return errObjectSize
	case io.EOF:
		if hex.EncodeToString(sha.Sum(nil)) != digest {
			return errObjectDigest
		}
		return ctx.Err()
	default:
		return err
	}
}

func (s *Objects) reserveBlob(ctx context.Context, repoID, digest string, size int64) (int64, string, bool, error) {
	kind, algorithm, hash := archiveapi.BlobKindRepository, archiveapi.HashAlgorithmSHA256, digest

	key := path.Join(string(kind), hash[:2], hash)
	tx, err := s.snapshots.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, "", false, err
	}
	defer tx.Rollback()
	var blobID int64
	var encoding string
	var indexedSize int64
	var alreadyVerified bool
	err = tx.QueryRowContext(ctx, `
SELECT blob.blob_id, blob.object_key, blob.storage_encoding, blob.byte_size,
       blob.verification_status = 'verified'
FROM mirror.repository_objects AS object JOIN mirror.blobs AS blob USING (blob_id)
WHERE object.repo_id = $1 AND object.sha256 = $2`, repoID, digest).
		Scan(&blobID, &key, &encoding, &indexedSize, &alreadyVerified)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		blobID, key, err = indexBlob(ctx, tx, kind, algorithm, hash, key, digest, size)
		if err != nil {
			return 0, "", false, err
		}
	case err != nil:
		return 0, "", false, err
	case encoding != "identity":
		return 0, "", false, ErrUnavailable
	case indexedSize != size:
		return 0, "", false, ErrHashMismatch
	}
	return blobID, key, alreadyVerified, tx.Commit()
}

func (s *Objects) publishBlob(ctx context.Context, repoID, digest string, blobID int64, md5Digest string) (bool, error) {
	tx, err := s.snapshots.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SELECT repo_id FROM mirror.repositories WHERE repo_id = $1 FOR UPDATE`, repoID); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `
UPDATE mirror.blobs SET verification_status = 'verified', last_seen_at = now(),
    last_verified_at = GREATEST(clock_timestamp(), last_verified_at + interval '1 microsecond')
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
	if count == 0 {
		var mappedID int64
		if err := tx.QueryRowContext(ctx, `
SELECT blob_id FROM mirror.repository_objects WHERE repo_id = $1 AND sha256 = $2`, repoID, digest).Scan(&mappedID); err != nil {
			return false, err
		}
		// 并发协商或上传可能先登记另一物理键。重试时按已有映射修复。
		if mappedID != blobID {
			return false, ErrUnavailable
		}
	}
	if md5Digest != "" {
		if _, err = tx.ExecContext(ctx, `INSERT INTO mirror.blob_digests (blob_id,algorithm,digest,verified_at) VALUES ($1,'md5',$2,now()) ON CONFLICT DO NOTHING`, blobID, md5Digest); err != nil {
			return false, err
		}
	}
	return count == 1, tx.Commit()
}

func indexBlob(ctx context.Context, tx *sql.Tx, kind archiveapi.BlobKind, algorithm archiveapi.HashAlgorithm, hash, key, digest string, size int64) (int64, string, error) {
	var blobID, indexedSize int64
	var indexedEncoding string
	var reservedDigest sql.NullString
	err := tx.QueryRowContext(ctx, `
INSERT INTO mirror.blobs (blob_kind, hash_algorithm, content_hash, object_key, byte_size, storage_sha256, verification_status, first_seen_at, last_seen_at)
VALUES ($1, $2, $3, $4, $5, $6, 'pending', now(), now())
ON CONFLICT (blob_kind, hash_algorithm, content_hash) DO NOTHING
RETURNING blob_id`, kind, algorithm, hash, key, size, digest).Scan(&blobID)
	if errors.Is(err, sql.ErrNoRows) {
		err = tx.QueryRowContext(ctx, `
SELECT blob_id, object_key, byte_size, storage_encoding, storage_sha256 FROM mirror.blobs
WHERE blob_kind = $1 AND hash_algorithm = $2 AND content_hash = $3 FOR UPDATE`,
			kind, algorithm, hash).Scan(&blobID, &key, &indexedSize, &indexedEncoding, &reservedDigest)
		if err != nil {
			return 0, "", err
		}
		if indexedEncoding != "identity" {
			return 0, "", ErrUnavailable
		}
		if indexedSize != size {
			return 0, "", ErrHashMismatch
		}
		if reservedDigest.Valid && reservedDigest.String != digest {
			return 0, "", ErrHashMismatch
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
	var id, size *int64
	var verifiedAt sql.NullTime
	err := s.snapshots.db.QueryRowContext(ctx, `
SELECT blob.blob_id, blob.object_key, blob.byte_size, blob.storage_encoding, blob.verification_status, blob.last_verified_at
FROM mirror.repositories AS repo
LEFT JOIN mirror.repository_objects AS object ON object.repo_id = repo.repo_id AND object.sha256 = $2
LEFT JOIN mirror.blobs AS blob USING (blob_id)
WHERE repo.repo_id = $1`, repoID, digest).Scan(&id, &key, &size, &encoding, &status, &verifiedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, ErrRepoNotFound
	}
	if err != nil {
		return nil, 0, err
	}
	if key == nil {
		return nil, 0, ErrObjectNotFound
	}
	if *encoding != "identity" {
		return nil, 0, ErrUnavailable
	}
	if *status != "verified" {
		return nil, 0, ErrObjectUnverified
	}
	object := indexedObject{id: *id, key: *key, size: *size, verifiedAt: verifiedAt}
	file, err := s.backend.Open(ctx, object.key, object.size)
	if err != nil {
		if failure := s.recordObjectFailure(ctx, object, err); failure != nil {
			return nil, 0, errors.Join(ErrUnavailable, failure)
		}
		return nil, 0, ErrObjectUnverified
	}
	return &objectRead{ReadCloser: file, objects: s, object: object}, object.size, nil
}

func (s *Objects) OpenFile(ctx context.Context, repoID, commitID, filename string) (io.ReadCloser, int64, error) {
	if !archive.ValidPath(filename) {
		return nil, 0, ErrInvalidArgument
	}
	files, err := s.snapshots.ListFiles(ctx, repoID, commitID)
	if err != nil {
		return nil, 0, err
	}
	index, found := slices.BinarySearchFunc(files, filename, func(file archiveapi.RepositoryFile, name string) int {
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

// FileStatus 只读取固定提交中某路径对应对象的校验状态，不打开正文。
// 条件请求用它确认对象仍可复用后再返回 304。
func (s *Objects) FileStatus(ctx context.Context, repoID, commitID, filename string) (string, error) {
	if !archive.ValidPath(filename) {
		return "", ErrInvalidArgument
	}
	var status string
	err := s.snapshots.db.QueryRowContext(ctx, `
SELECT coalesce(blob.verification_status,'')
FROM mirror.repository_commits AS commit
CROSS JOIN LATERAL jsonb_array_elements(commit.files) AS file
LEFT JOIN mirror.repository_objects AS object
  ON object.repo_id = commit.repo_id AND object.sha256 = file->>'sha256'
LEFT JOIN mirror.blobs AS blob ON blob.blob_id = object.blob_id
WHERE commit.repo_id = $1 AND commit.commit_id = $2 AND file->>'path' = $3`,
		repoID, commitID, filename).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrFileNotFound
	}
	if err != nil {
		return "", err
	}
	if status == "" {
		return "", ErrObjectUnverified
	}
	return status, nil
}
