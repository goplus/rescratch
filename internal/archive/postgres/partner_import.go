package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
)

func (s *Snapshots) ImportProject(ctx context.Context, p archive.Partner, key string, project int64, version string) (archive.ImportResult, bool, error) {
	var result archive.ImportResult
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return result, false, err
	}
	defer tx.Rollback()
	// 同一接入方重试时先找原回执，即使官方作品已更新也不重新选择版本。
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,22))`, p.ID+"/"+key); err != nil {
		return result, false, err
	}
	var previous int64
	var requested string
	err = tx.QueryRowContext(ctx, `SELECT project_id,requested_version,source_version,repo_id,commit_id FROM mirror.partner_imports WHERE partner_id=$1 AND request_id=$2`, p.ID, key).Scan(&previous, &requested, &result.SourceVersion, &result.RepoID, &result.CommitID)
	if err == nil {
		if previous != project || requested != version {
			return result, false, archive.ErrOperationMismatch
		}
		return result, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return result, false, err
	}
	var source, commit string
	var complete bool
	err = tx.QueryRowContext(ctx, `SELECT v.repo_id,v.commit_id,v.version_id,v.complete FROM mirror.projects p JOIN mirror.project_versions v USING(project_id)
 WHERE p.project_id=$1 AND v.version_id=coalesce(nullif($2::text,''),p.current_version_id) AND v.commit_id IS NOT NULL AND v.repo_id=$3 FOR SHARE OF v`, project, version, archive.ProjectRepoID(project)).Scan(&source, &commit, &result.SourceVersion, &complete)
	if errors.Is(err, sql.ErrNoRows) {
		return result, false, archive.ErrSourceAbsent
	}
	if err != nil {
		return result, false, err
	}
	if !complete {
		return result, false, archive.ErrObjectRequired
	}
	files, err := listFiles(ctx, tx, source, commit)
	if err != nil {
		return result, false, err
	}
	result.RepoID = "import-" + uuid.NewString()
	if err = insertOwned(ctx, tx, p, result.RepoID); err != nil {
		return result, false, err
	}
	// 只复制选中提交引用的对象，仓库和首个提交同时对外可见。
	_, err = tx.ExecContext(ctx, `INSERT INTO mirror.repository_objects(repo_id,sha256,blob_id)
 SELECT $1,o.sha256,o.blob_id FROM mirror.repository_objects o WHERE o.repo_id=$2 AND o.sha256 IN
 (SELECT f.sha256 FROM mirror.repository_commits c CROSS JOIN LATERAL jsonb_to_recordset(c.files) AS f(sha256 text) WHERE c.repo_id=$2 AND c.commit_id=$3)`, result.RepoID, source, commit)
	if err != nil {
		return result, false, err
	}
	if err = reserveAppBytes(ctx, tx, p, result.RepoID, "", 0); err != nil {
		return result, false, err
	}
	if err := verifyPartnerWrite(ctx, tx, result.RepoID); err != nil {
		return result, false, err
	}
	receipt, _, err := commitInTransaction(ctx, tx, result.RepoID, key, SnapshotRequest{Mode: archivebase.CommitModeMain, Files: files})
	if err != nil {
		return result, false, err
	}
	result.CommitID = receipt.CommitID
	_, err = tx.ExecContext(ctx, `INSERT INTO mirror.partner_imports(partner_id,request_id,project_id,requested_version,source_version,repo_id,commit_id) VALUES($1,$2,$3,$4,$5,$6,$7)`, p.ID, key, project, version, result.SourceVersion, result.RepoID, result.CommitID)
	if err != nil {
		return result, false, err
	}
	return result, true, tx.Commit()
}
