package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/goplus/rescratch/internal/archive"
)

func (s *Snapshots) BrowseRepositories(ctx context.Context, owner, after, search string) ([]archive.PublicRepository, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT r.repo_id,coalesce(c.commit_id,''),coalesce(c.message,''),coalesce(jsonb_array_length(c.files),0)
 FROM mirror.repositories r LEFT JOIN mirror.repository_commits c ON c.repo_id=r.repo_id AND c.commit_id=r.main_commit_id
 WHERE (($3='' AND r.is_public) OR r.owner_id=nullif($3,'')) AND r.repo_id>$1 AND strpos(lower(r.repo_id),lower($2))>0 ORDER BY r.repo_id LIMIT 51`, after, search, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []archive.PublicRepository{}
	for rows.Next() {
		var item archive.PublicRepository
		if err = rows.Scan(&item.ID, &item.Head, &item.Message, &item.FileCount); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (s *Snapshots) BrowseHistory(ctx context.Context, owner, repo, start string) (string, []archive.PublicCommit, error) {
	var head string
	err := s.db.QueryRowContext(ctx, `SELECT coalesce(main_commit_id,'') FROM mirror.repositories WHERE repo_id=$1 AND (($2='' AND is_public) OR owner_id=nullif($2,''))`, repo, owner).Scan(&head)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil, archive.ErrRepoAbsent
	}
	if err != nil {
		return "", nil, err
	}
	if start == "" {
		start = head
	}
	// 主线只允许快进，沿父提交读取，不把 detached 快照放进历史。
	rows, err := s.db.QueryContext(ctx, `WITH RECURSIVE history AS (
 SELECT commit_id,parent_commit_id,message,1 AS depth FROM mirror.repository_commits WHERE repo_id=$1 AND commit_id=$2 AND mode='main'
 UNION ALL SELECT c.commit_id,c.parent_commit_id,c.message,h.depth+1 FROM history h JOIN mirror.repository_commits c ON c.repo_id=$1 AND c.commit_id=h.parent_commit_id WHERE c.mode='main' AND h.depth<50)
 SELECT commit_id,coalesce(parent_commit_id,''),coalesce(message,'') FROM history ORDER BY depth`, repo, start)
	if err != nil {
		return "", nil, err
	}
	defer rows.Close()
	items := []archive.PublicCommit{}
	for rows.Next() {
		var c archive.PublicCommit
		if err = rows.Scan(&c.ID, &c.Parent, &c.Message); err != nil {
			return "", nil, err
		}
		items = append(items, c)
	}
	if err = rows.Err(); err != nil {
		return "", nil, err
	}
	if start != "" && len(items) == 0 {
		return "", nil, archive.ErrCommitAbsent
	}
	return head, items, nil
}

func (s *Snapshots) CheckBrowseCommit(ctx context.Context, owner, repo, commit string) error {
	var ok bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mirror.repositories r JOIN mirror.repository_commits c USING(repo_id)
 WHERE r.repo_id=$1 AND (($3='' AND r.is_public) OR r.owner_id=nullif($3,'')) AND c.commit_id=$2 AND c.mode='main')`, repo, commit, owner).Scan(&ok)
	if err == nil && !ok {
		return archive.ErrCommitAbsent
	}
	return err
}

// 自助身份可读自己的仓库；跨应用只允许公开主线，不能凭提交 ID 读取其他快照。
func (s *Snapshots) CheckAppRead(ctx context.Context, id, repo, commit string) error {
	var allowed bool
	err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mirror.repositories r
 WHERE r.repo_id=$1 AND (r.owner_id=$2 OR (r.is_public AND ($3::text='' OR EXISTS(
 SELECT 1 FROM mirror.repository_commits c WHERE c.repo_id=r.repo_id AND c.commit_id=$3 AND c.mode='main')))))`, repo, id, commit).Scan(&allowed)
	if err != nil {
		return err
	}
	if !allowed {
		return archive.ErrRepoAbsent
	}
	return nil
}
