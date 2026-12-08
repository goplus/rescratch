package postgres

import (
	"context"
	"database/sql"
	"errors"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/lib/pq"
)

// HeadInTx 可锁定仓库头，将依赖该头的判断和提交放在同一个事务内。
func (*Objects) HeadInTx(ctx context.Context, tx *sql.Tx, repoID string, forUpdate bool) (*string, error) {
	return readHead(ctx, tx, repoID, forUpdate)
}

// FilesInTx 在调用方的读视图中读取指定提交的文件清单。
func (*Objects) FilesInTx(ctx context.Context, tx *sql.Tx, repoID, commitID string) ([]archiveapi.RepositoryFile, error) {
	return listFiles(ctx, tx, repoID, commitID)
}

// CommitInTx 将快照及引用写入已有事务。事务的提交或回滚由调用方负责。
func (*Objects) CommitInTx(ctx context.Context, tx *sql.Tx, repoID, operationID string, request SnapshotRequest) (archiveapi.CommitReceipt, bool, error) {
	return commitInTransaction(ctx, tx, repoID, operationID, request)
}

// ApplyInTx executes the decision inside the surrounding catalog publication.
func (*Objects) ApplyInTx(ctx context.Context, tx *sql.Tx, repo string, d archive.Decision, trees archive.Trees) (archive.Commit, error) {
	return (snapshotTransaction{tx}).Apply(ctx, repo, d, trees)
}

// VerifiedObjectID 核对当前仓库的对象摘要、长度和可选的 MD5，返回可关联的对象编号。
func (s *Objects) VerifiedObjectID(ctx context.Context, tx *sql.Tx, repoID, digest string, size int64, md5 string) (int64, error) {
	if !archive.ValidIdentifier(repoID) || !sha256Pattern.MatchString(digest) || size < 0 || (md5 != "" && !archive.ValidMD5(md5)) {
		return 0, ErrInvalidArgument
	}
	var db rowReader = s.snapshots.db
	if tx != nil {
		db = tx
	}
	var id int64
	err := db.QueryRowContext(ctx, `
SELECT b.blob_id FROM mirror.repository_objects r JOIN mirror.blobs b USING (blob_id)
WHERE r.repo_id = $1 AND r.sha256 = $2 AND b.byte_size = $3
  AND b.verification_status = 'verified' AND b.storage_encoding = 'identity'
  AND ($4 = '' OR (b.blob_kind = 'asset' AND b.hash_algorithm = 'md5' AND b.content_hash = $4)
       OR EXISTS (SELECT 1 FROM mirror.blob_digests d
                  WHERE d.blob_id = b.blob_id AND d.algorithm = 'md5' AND d.digest = $4))`, repoID, digest, size, md5).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrObjectRequired
	}
	return id, err
}

// VerifiedObjectsByID 仅返回已登记到指定仓库且通过校验的对象引用。
func (*Objects) VerifiedObjectsByID(ctx context.Context, tx *sql.Tx, repoID string, ids []int64) (map[int64]archiveapi.Object, error) {
	if !archive.ValidIdentifier(repoID) {
		return nil, ErrInvalidArgument
	}
	found := make(map[int64]archiveapi.Object, len(ids))
	if len(ids) == 0 {
		return found, nil
	}
	rows, err := tx.QueryContext(ctx, `
SELECT r.blob_id, r.sha256, b.byte_size
FROM mirror.repository_objects r JOIN mirror.blobs b USING (blob_id)
WHERE r.repo_id = $1 AND r.blob_id = ANY($2::bigint[])
  AND b.verification_status = 'verified' AND b.storage_encoding = 'identity'`, repoID, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var obj archiveapi.Object
		if err := rows.Scan(&id, &obj.SHA256, &obj.Size); err != nil {
			return nil, err
		}
		found[id] = obj
	}
	return found, rows.Err()
}
