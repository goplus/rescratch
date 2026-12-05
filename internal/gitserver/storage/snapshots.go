package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/goplus/rescratch/model"
)

var (
	ErrInvalidArgument   = errors.New("invalid storage argument")
	ErrRepoNotFound      = errors.New("repository not found")
	ErrCommitNotFound    = errors.New("commit not found")
	ErrObjectRequired    = errors.New("verified repository object required")
	ErrOperationMismatch = errors.New("operation already used with a different request")
)

type RefConflict struct {
	CurrentHead *string
}

func (e *RefConflict) Error() string {
	return "main ref does not match expected head"
}

type SnapshotRequest struct {
	Mode    model.CommitMode
	Message *string
	// main 模式下表示调用方期望的当前头，detached 模式下表示可选的父提交。
	ParentCommitID *string
	Files          []model.RepositoryFile
}

type Receipt struct {
	OperationID      string  `json:"operationId"`
	CommitID         string  `json:"commitId"`
	TreeDigest       string  `json:"treeDigest"`
	Ref              *string `json:"ref"`
	PreviousCommitID *string `json:"previousCommitId"`
}

type Snapshots struct {
	db *sql.DB
}

func NewSnapshots(db *sql.DB) *Snapshots {
	return &Snapshots{db: db}
}

func (s *Snapshots) CreateRepository(ctx context.Context, repoID string) (created bool, err error) {
	if !identifierPattern.MatchString(repoID) {
		return false, ErrInvalidArgument
	}
	result, err := s.db.ExecContext(ctx, `
INSERT INTO mirror.repositories (repo_id) VALUES ($1) ON CONFLICT (repo_id) DO NOTHING`, repoID)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}

func (s *Snapshots) MainHead(ctx context.Context, repoID string) (*string, error) {
	return readHead(ctx, s.db, repoID, false)
}

type rowReader interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readHead(ctx context.Context, db rowReader, repoID string, forUpdate bool) (*string, error) {
	if !identifierPattern.MatchString(repoID) {
		return nil, ErrInvalidArgument
	}
	query := "SELECT main_commit_id FROM mirror.repositories WHERE repo_id = $1"
	if forUpdate {
		query += " FOR UPDATE"
	}
	var head *string
	err := db.QueryRowContext(ctx, query, repoID).Scan(&head)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrRepoNotFound
	}
	return head, err
}

func (s *Snapshots) Commit(ctx context.Context, repoID, operationID string, request SnapshotRequest) (Receipt, bool, error) {
	if !identifierPattern.MatchString(operationID) {
		return Receipt{}, false, ErrInvalidArgument
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return Receipt{}, false, err
	}
	defer tx.Rollback()

	receipt, created, err := commitInTransaction(ctx, tx, repoID, operationID, request)
	if err != nil {
		return Receipt{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Receipt{}, false, err
	}
	return receipt, created, nil
}

func commitInTransaction(ctx context.Context, tx *sql.Tx, repoID, operationID string, request SnapshotRequest) (Receipt, bool, error) {
	if !identifierPattern.MatchString(repoID) ||
		(request.Mode != model.CommitModeMain && request.Mode != model.CommitModeDetached) ||
		(request.ParentCommitID != nil && !identifierPattern.MatchString(*request.ParentCommitID)) {
		return Receipt{}, false, ErrInvalidArgument
	}
	manifest, digest, err := canonicalManifest(request.Files)
	if err != nil {
		return Receipt{}, false, err
	}
	// 串行化同一仓库的快照提交与引用更新，避免并发重放各自插入提交。
	head, err := readHead(ctx, tx, repoID, true)
	if err != nil {
		return Receipt{}, false, err
	}

	// 先查原操作。即使 main 已前移，重放仍须返回当时的回执。
	receipt := Receipt{OperationID: operationID}
	var sameRequest bool
	var parent *string
	err = tx.QueryRowContext(ctx, `
SELECT commit_id, tree_digest, parent_commit_id,
       mode = $3 AND parent_commit_id IS NOT DISTINCT FROM $4 AND files = $5::jsonb AND message IS NOT DISTINCT FROM $6
FROM mirror.repository_commits WHERE repo_id = $1 AND operation_id = $2`,
		repoID, operationID, request.Mode, request.ParentCommitID, string(manifest), request.Message).
		Scan(&receipt.CommitID, &receipt.TreeDigest, &parent, &sameRequest)
	if err == nil {
		if !sameRequest {
			return Receipt{}, false, ErrOperationMismatch
		}
		if request.Mode == model.CommitModeMain {
			receipt.Ref = new("refs/heads/main")
			receipt.PreviousCommitID = parent
		}
		return receipt, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Receipt{}, false, err
	}

	if request.Mode == model.CommitModeMain {
		if (head == nil) != (request.ParentCommitID == nil) ||
			(head != nil && *head != *request.ParentCommitID) {
			return Receipt{}, false, &RefConflict{CurrentHead: head}
		}
	} else if request.ParentCommitID != nil {
		var parentExists bool
		err = tx.QueryRowContext(ctx, `
SELECT EXISTS (SELECT 1 FROM mirror.repository_commits WHERE repo_id = $1 AND commit_id = $2)`,
			repoID, request.ParentCommitID).Scan(&parentExists)
		if err != nil {
			return Receipt{}, false, err
		}
		if !parentExists {
			return Receipt{}, false, ErrCommitNotFound
		}
	}

	// 提交事务只核对已校验的对象索引，文件字节由上传流程校验。
	var objectMissing bool
	err = tx.QueryRowContext(ctx, `
SELECT EXISTS (
    SELECT 1
    FROM jsonb_to_recordset($2::jsonb) AS file(sha256 text, size bigint)
    WHERE NOT EXISTS (
        SELECT 1
        FROM mirror.repository_objects AS object
        JOIN mirror.blobs AS blob USING (blob_id)
        WHERE object.repo_id = $1 AND object.sha256 = file.sha256
          AND blob.verification_status = 'verified' AND blob.byte_size = file.size
          AND blob.storage_encoding = 'identity'
    )
)`, repoID, string(manifest)).Scan(&objectMissing)
	if err != nil {
		return Receipt{}, false, err
	}
	if objectMissing {
		return Receipt{}, false, ErrObjectRequired
	}

	receipt.CommitID = uuid.NewString()
	receipt.TreeDigest = digest
	_, err = tx.ExecContext(ctx, `
INSERT INTO mirror.repository_commits
    (repo_id, commit_id, operation_id, mode, parent_commit_id, tree_digest, files, message)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8)`,
		repoID, receipt.CommitID, operationID, request.Mode, request.ParentCommitID, digest, string(manifest), request.Message)
	if err != nil {
		return Receipt{}, false, err
	}
	if request.Mode == model.CommitModeMain {
		result, err := tx.ExecContext(ctx, `
UPDATE mirror.repositories SET main_commit_id = $2
WHERE repo_id = $1 AND main_commit_id IS NOT DISTINCT FROM $3`, repoID, receipt.CommitID, request.ParentCommitID)
		if err != nil {
			return Receipt{}, false, err
		}
		count, err := result.RowsAffected()
		if err != nil {
			return Receipt{}, false, err
		}
		if count != 1 {
			return Receipt{}, false, &RefConflict{CurrentHead: head}
		}
		receipt.Ref = new("refs/heads/main")
		receipt.PreviousCommitID = head
	}
	return receipt, true, nil
}

func (s *Snapshots) ListFiles(ctx context.Context, repoID, commitID string) ([]model.RepositoryFile, error) {
	return listFiles(ctx, s.db, repoID, commitID)
}

func listFiles(ctx context.Context, db rowReader, repoID, commitID string) ([]model.RepositoryFile, error) {
	if !identifierPattern.MatchString(repoID) || !identifierPattern.MatchString(commitID) {
		return nil, ErrInvalidArgument
	}
	var manifest []byte
	err := db.QueryRowContext(ctx, `
SELECT commit.files FROM mirror.repositories AS repo
LEFT JOIN mirror.repository_commits AS commit ON commit.repo_id = repo.repo_id AND commit.commit_id = $2
WHERE repo.repo_id = $1`, repoID, commitID).Scan(&manifest)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrRepoNotFound
	}
	if err != nil {
		return nil, err
	}
	if manifest == nil {
		return nil, ErrCommitNotFound
	}
	var files []model.RepositoryFile
	if err := json.Unmarshal(manifest, &files); err != nil {
		return nil, fmt.Errorf("decode stored manifest: %w", err)
	}
	return files, nil
}
