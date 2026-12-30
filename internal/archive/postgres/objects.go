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
	"regexp"
	"sync"
	"time"

	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
)

var (
	ErrObjectNotFound   = archive.ErrObjectAbsent
	ErrFileNotFound     = archive.ErrFileAbsent
	ErrHashMismatch     = archive.ErrHashMismatch
	ErrUnavailable      = archive.ErrUnavailable
	ErrObjectUnverified = archive.ErrObjectUnverified
	errObjectSize       = archive.ErrObjectSize
	errObjectDigest     = errors.New("archived object digest mismatch")
)

var ErrInvalidArgument = archive.ErrInvalidArgument
var ErrRepoNotFound = archive.ErrRepoAbsent
var sha256Pattern = regexp.MustCompile(`^[a-f0-9]{64}$`)

// Objects retains attachment reads and independent avatar uploads.
type Objects struct {
	db                         *sql.DB
	backend                    archive.Backend
	uploads                    sync.RWMutex
	closed                     bool
	reservations, publications objectQueue
}

func NewObjects(db *sql.DB, backend archive.Backend) *Objects {
	return &Objects{db: db, backend: backend}
}
func (s *Objects) Close() error {
	s.uploads.Lock()
	defer s.uploads.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.backend.Close()
}

type indexedObject struct {
	id         int64
	key        string
	size       int64
	verifiedAt sql.NullTime
}

func (s *Objects) recordObjectFailure(ctx context.Context, object indexedObject, cause error) error {
	var status string
	switch {
	case errors.Is(cause, context.DeadlineExceeded):
		return errors.Join(ErrUnavailable, cause)
	case errors.Is(cause, fs.ErrNotExist):
		status = "missing"
	case errors.Is(cause, errObjectSize), errors.Is(cause, errObjectDigest):
		status = "bad_hash"
	default:
		return cause
	}
	// 读取或协商期间若已有补传发布，旧结果不能覆盖新的验证状态。
	_, err := s.db.ExecContext(ctx, `
UPDATE mirror.blobs SET verification_status = $2
WHERE blob_id = $1 AND verification_status = 'verified'
  AND last_verified_at IS NOT DISTINCT FROM $3::timestamptz`, object.id, status, object.verifiedAt)
	return err
}

func (s *Objects) upload(ctx context.Context, repoID, digest, md5Digest string, size int64, body io.Reader, kind archivebase.BlobKind) (bool, error) {
	s.uploads.RLock()
	defer s.uploads.RUnlock()
	if s.closed {
		return false, ErrUnavailable
	}
	if !sha256Pattern.MatchString(digest) || (md5Digest != "" && !archive.ValidMD5(md5Digest)) || size < 0 {
		return false, ErrInvalidArgument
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
	return s.install(finalize, repoID, digest, md5Digest, file.Name(), size, kind)
}

func (s *Objects) install(ctx context.Context, repoID, digest, md5Digest, temp string, size int64, kind archivebase.BlobKind) (bool, error) {
	blobID, key, alreadyVerified, err := s.reserveBlob(ctx, repoID, digest, size, kind)
	if err != nil {
		return false, err
	}
	if alreadyVerified {
		err := s.verifyStoredObject(ctx, key, digest, size)
		switch {
		case err == nil:
			var verified bool
			if err := s.db.QueryRowContext(ctx, `
SELECT verification_status = 'verified' FROM mirror.blobs WHERE blob_id = $1`, blobID).Scan(&verified); err != nil {
				return false, err
			}
			if verified {
				if md5Digest != "" {
					_, err = s.db.ExecContext(ctx, `INSERT INTO mirror.blob_digests (blob_id,algorithm,digest,verified_at) VALUES ($1,'md5',$2,now()) ON CONFLICT DO NOTHING`, blobID, md5Digest)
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

func (s *Objects) reserveBlob(ctx context.Context, repoID, digest string, size int64, kind archivebase.BlobKind) (int64, string, bool, error) {
	r := &objectWrite{ctx: ctx, repo: repoID, sha: digest, size: size, kind: string(kind)}
	err := s.reservations.submit(r, s.db, reserveObjects)
	return r.id, r.key, r.verified, err
}

func (s *Objects) publishBlob(ctx context.Context, repoID, digest string, blobID int64, md5Digest string) (bool, error) {
	r := &objectWrite{ctx: ctx, repo: repoID, sha: digest, id: blobID, md5: md5Digest}
	err := s.publications.submit(r, s.db, publishObjects)
	return err == nil && r.created, err
}

func (s *Objects) OpenObject(ctx context.Context, repoID, digest string) (io.ReadCloser, int64, error) {
	if !archive.ValidIdentifier(repoID) || !sha256Pattern.MatchString(digest) {
		return nil, 0, ErrInvalidArgument
	}
	var key, encoding, status *string
	var id, size *int64
	var verifiedAt sql.NullTime
	err := s.db.QueryRowContext(ctx, `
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
	return s.verifiedReader(ctx, object, digest, file)
}
