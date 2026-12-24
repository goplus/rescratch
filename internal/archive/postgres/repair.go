package postgres

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"slices"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
)

// VersionAsset 核对已登记的版本和文件。只读查询不会上传对象或发起跨仓复用。
// 修复与归档使用同一作品锁，旧版本的修复只推进该版本的快照。
func (s *Service) VersionAsset(ctx context.Context, id int64, version, name string, obj *api.Object) (api.AssetReceipt, error) {
	out := api.AssetReceipt{ProjectID: id, VersionID: version, MD5Ext: name, RepoID: RepoID(id)}
	if id <= 0 || !sha256Pattern.MatchString(version) || !assetPathPattern.MatchString(name) {
		return out, ErrInvalidArgument
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: obj == nil})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if obj != nil {
		if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1::bigint)`, id); err != nil {
			return out, err
		}
	}
	var status string
	var current bool
	err = tx.QueryRowContext(ctx, `SELECT v.commit_id,a.status,coalesce(p.current_version_id=v.version_id,false)
		FROM mirror.project_versions v JOIN mirror.project_version_assets a USING(project_id,version_id)
		JOIN mirror.projects p USING(project_id)
		WHERE v.project_id=$1 AND v.version_id=$2 AND a.md5ext=$3 AND v.repo_id=$4 AND v.commit_id IS NOT NULL`,
		id, version, name, out.RepoID).Scan(&out.CommitID, &status, &current)
	if errors.Is(err, sql.ErrNoRows) {
		return out, archive.ErrFileAbsent
	}
	if err != nil {
		return out, err
	}
	files, err := s.repository.FilesInTx(ctx, tx, out.RepoID, out.CommitID)
	if err != nil {
		return out, err
	}
	at := slices.IndexFunc(files, func(f archive.File) bool { return f.Path == name })
	if obj == nil {
		if at >= 0 && status == "ok" {
			f := files[at]
			_, err := s.repository.VerifiedObjectID(ctx, tx, out.RepoID, f.SHA256, f.Size, name[:32])
			if err == nil {
				out.Object = &api.Object{SHA256: f.SHA256, Size: f.Size}
			} else if !errors.Is(err, ErrObjectRequired) {
				return out, err
			}
		}
		return out, tx.Commit()
	}
	blob, err := s.repository.VerifiedObjectID(ctx, tx, out.RepoID, obj.SHA256, obj.Size, name[:32])
	if err != nil {
		return out, err
	}
	file := archive.File{Path: name, SHA256: obj.SHA256, Size: obj.Size}
	if at >= 0 && files[at] != file {
		return out, archive.ErrHashMismatch
	}
	if at < 0 {
		head, err := s.repository.HeadInTx(ctx, tx, out.RepoID, true)
		if err != nil {
			return out, err
		}
		if head == nil {
			return out, archive.ErrCommitAbsent
		}
		updated := append(slices.Clone(files), file)
		slices.SortFunc(updated, func(a, b archive.File) int { return cmp.Compare(a.Path, b.Path) })
		trees := archive.Trees{
			Snapshot: archive.Tree{Kind: archivebase.SnapshotKindReplace, ExpectedHead: head, Files: updated},
			Previous: &archive.Tree{CommitID: out.CommitID, Files: files},
			Current:  &archive.Tree{CommitID: *head},
		}
		trees.Current.Files, err = s.repository.FilesInTx(ctx, tx, out.RepoID, *head)
		if err != nil {
			return out, err
		}
		decision, improved, err := trees.Decision(!current)
		if err != nil {
			return out, err
		}
		if !improved {
			return out, archive.ErrStaleHead
		}
		commit, err := s.repository.ApplyInTx(ctx, tx, out.RepoID, decision, trees)
		if err != nil {
			return out, err
		}
		out.CommitID = commit.CommitID
	}
	if _, err = tx.ExecContext(ctx, `UPDATE mirror.assets SET blob_id=$2,content_sha256=$3,status='verified',last_checked_at=now()
		WHERE md5ext=$1`, name, blob, obj.SHA256); err != nil {
		return out, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE mirror.project_version_assets SET status='ok',last_checked_at=now()
		WHERE project_id=$1 AND version_id=$2 AND md5ext=$3`, id, version, name); err != nil {
		return out, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE mirror.project_versions SET commit_id=$3,missing_asset_count=n,complete=(n=0),
		incomplete_reason=CASE WHEN n>0 THEN incomplete_reason END FROM
		(SELECT count(*) AS n FROM mirror.project_version_assets WHERE project_id=$1 AND version_id=$2 AND status<>'ok') counts
		WHERE project_id=$1 AND version_id=$2`, id, version, out.CommitID)
	if err != nil {
		return out, err
	}
	out.Object = obj
	return out, tx.Commit()
}
