package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/goplus/rescratch/model"
)

func (s *Objects) PutThumbnail(ctx context.Context, digest string, data []byte) error {
	if fmt.Sprintf("%x", sha256.Sum256(data)) != digest {
		return ErrHashMismatch
	}
	tx, err := s.snapshots.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	size := int64(len(data))
	id, key, err := indexBlob(ctx, tx, model.BlobKindThumbnail, model.HashAlgorithmSHA256, digest, "thumbnail/"+digest, digest, size)
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	// 物理写入可重试，只有读回并核验原字节后才发布业务引用。
	f, cleanup, err := s.backend.stage()
	if err != nil {
		return err
	}
	defer cleanup()
	_, err = f.Write(data)
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err = s.backend.put(ctx, key, f.Name()); err != nil {
		return err
	}
	if err = s.verifyStoredObject(ctx, key, digest, size); err != nil {
		return err
	}
	_, err = s.snapshots.db.ExecContext(ctx, `UPDATE mirror.blobs SET verification_status='verified',last_seen_at=now(),last_verified_at=now() WHERE blob_id=$1`, id)
	return err
}
