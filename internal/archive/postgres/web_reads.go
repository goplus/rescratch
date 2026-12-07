package postgres

import (
	"context"
	"database/sql"
	"io"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/lib/pq"
)

// OpenBlob opens a Catalog attachment or a legacy file without a repository mapping.
// The caller has already selected this immutable reference from its Catalog view.
func (s *Objects) OpenBlob(ctx context.Context, id int64) (io.ReadCloser, error) {
	object := indexedObject{id: id}
	var encoding, status string
	err := s.snapshots.db.QueryRowContext(ctx, `SELECT object_key,byte_size,storage_encoding,verification_status,last_verified_at FROM mirror.blobs WHERE blob_id=$1`, id).
		Scan(&object.key, &object.size, &encoding, &status, &object.verifiedAt)
	if err != nil {
		return nil, err
	}
	if encoding != "identity" || status != "verified" {
		return nil, ErrUnavailable
	}
	file, err := s.backend.Open(ctx, object.key, object.size)
	if err != nil {
		return nil, err
	}
	return &objectRead{ReadCloser: file, objects: s, object: object}, nil
}

type objectRead struct {
	io.ReadCloser
	objects *Objects
	object  indexedObject
}

// MarkCorrupt records a digest failure against the verification seen when this stream opened.
func (r *objectRead) MarkCorrupt(ctx context.Context) error {
	return r.objects.recordObjectFailure(ctx, r.object, errObjectDigest)
}

type IndexDB interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// ReadIndex reads immutable Storage metadata using either a pool or an existing transaction.
type ReadIndex struct{ db IndexDB }

func NewReadIndex(db IndexDB) *ReadIndex { return &ReadIndex{db} }

func (r *ReadIndex) ListFiles(ctx context.Context, repo, commit string) ([]archiveapi.RepositoryFile, error) {
	return listFiles(ctx, r.db, repo, commit)
}

// BlobInfo is the immutable identity of a Catalog attachment or pre-repository object.
type BlobInfo struct {
	ID, Size                  int64
	Algorithm, Digest, Status string
}

func (r *ReadIndex) Describe(ctx context.Context, ids []int64) (map[int64]BlobInfo, error) {
	result := make(map[int64]BlobInfo, len(ids))
	rows, err := r.db.QueryContext(ctx, `SELECT blob_id,byte_size,coalesce(hash_algorithm,''),coalesce(content_hash,''),verification_status FROM mirror.blobs WHERE blob_id=ANY($1::bigint[])`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var b BlobInfo
		if err := rows.Scan(&b.ID, &b.Size, &b.Algorithm, &b.Digest, &b.Status); err != nil {
			return nil, err
		}
		result[b.ID] = b
	}
	return result, rows.Err()
}

func (r *ReadIndex) Sizes(ctx context.Context, ids []int64) (map[int64]int64, error) {
	result := make(map[int64]int64, len(ids))
	rows, err := r.db.QueryContext(ctx, `SELECT blob_id,byte_size FROM mirror.blobs WHERE blob_id=ANY($1::bigint[])`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id, size int64
		if err := rows.Scan(&id, &size); err != nil {
			return nil, err
		}
		result[id] = size
	}
	return result, rows.Err()
}
