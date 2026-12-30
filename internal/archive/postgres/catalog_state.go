package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/goplus/rescratch/internal/archive"
	"github.com/lib/pq"
)

const RepoPrefix = archive.ProjectRepoPrefix

func RepoID(id int64) string { return archive.ProjectRepoID(id) }

// ProjectRepoID applies the same unpublished-project fallback and binding check as ProjectState.
func (s *Service) ProjectRepoID(ctx context.Context, id int64) (string, error) {
	expected := RepoID(id)
	var repo string
	err := s.db.QueryRowContext(ctx, `SELECT coalesce(repo_id,$2) FROM mirror.projects WHERE project_id=$1`, id, expected).Scan(&repo)
	if errors.Is(err, sql.ErrNoRows) {
		return expected, nil
	}
	if err != nil {
		return "", err
	}
	if repo != expected {
		return "", ErrInvalidArgument
	}
	return repo, nil
}

func (s *Service) ProjectState(ctx context.Context, id int64) (archive.State, error) {
	// Catalog facts and Storage refs must all describe the same publication.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return archive.State{}, err
	}
	defer tx.Rollback()
	state := archive.State{ProjectID: id, RepoID: RepoID(id)}
	err = tx.QueryRowContext(ctx, `SELECT coalesce(repo_id,$2), status, last_observed_at FROM mirror.projects WHERE project_id=$1`,
		id, state.RepoID).Scan(&state.RepoID, &state.Status, &state.LastObservedAt)
	switch {
	case err == nil:
		state.Exists = true
	case !errors.Is(err, sql.ErrNoRows):
		return archive.State{}, err
	}
	if state.RepoID != RepoID(id) {
		return archive.State{}, ErrInvalidArgument
	}
	if s.metadata != nil {
		return state, tx.Commit()
	}
	state.Head, err = s.repository.HeadInTx(ctx, tx, state.RepoID, false)
	if err != nil && !errors.Is(err, ErrRepoNotFound) {
		return archive.State{}, err
	}
	if state.Exists {
		state.Current, err = s.currentVersion(ctx, tx, id)
		if err != nil {
			return archive.State{}, err
		}
		state.Thumbnail, state.ThumbnailModified, err = s.latestAttachment(ctx, tx, state, true)
		if err != nil {
			return archive.State{}, err
		}
		state.RawMetadata, _, err = s.latestAttachment(ctx, tx, state, false)
		if err != nil {
			return archive.State{}, err
		}
	}
	return state, tx.Commit()
}

func (s *Service) currentVersion(ctx context.Context, tx *sql.Tx, id int64) (*archive.PublishedVersion, error) {
	var version archive.PublishedVersion
	var repo string
	err := tx.QueryRowContext(ctx, `SELECT v.repo_id, v.version_id, v.commit_id, v.format, v.complete,
 (SELECT upstream_modified_at FROM mirror.observations WHERE project_id=$1 AND version_id=v.version_id AND result='ok'
 ORDER BY observed_at DESC, observation_id DESC LIMIT 1)
 FROM mirror.projects p JOIN mirror.project_versions v ON v.project_id=p.project_id AND v.version_id=p.current_version_id
 WHERE p.project_id=$1 AND v.commit_id IS NOT NULL`, id).
		Scan(&repo, &version.VersionID, &version.CommitID, &version.Source.Format, &version.Complete, &version.Modified)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	version.Files, err = s.repository.FilesInTx(ctx, tx, repo, version.CommitID)
	if err != nil {
		return nil, err
	}
	objects := make(map[string]archive.File, len(version.Files))
	for _, file := range version.Files {
		objects[file.Path] = file
		if file.SHA256 == version.VersionID && version.Source.Path == "" {
			switch file.Path {
			case "project.json", "project.sb2", "project.sb", "project.bin":
				version.Source.File = file
			}
		}
	}
	if version.Source.Path == "" {
		return nil, nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT md5ext,status FROM mirror.project_version_assets
 WHERE project_id=$1 AND version_id=$2 ORDER BY md5ext`, id, version.VersionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	version.Assets = []archive.PublishedAsset{}
	for rows.Next() {
		var asset archive.PublishedAsset
		if err := rows.Scan(&asset.MD5Ext, &asset.Status); err != nil {
			return nil, err
		}
		if obj, ok := objects[asset.MD5Ext]; ok {
			asset.Object = &archive.Object{SHA256: obj.SHA256, Size: obj.Size}
		}
		version.Assets = append(version.Assets, asset)
	}
	return &version, rows.Err()
}

// latestAttachment reads only a bounded window of candidates at a time. Checking
// the two kinds separately avoids walking all thumbnails if metadata is absent.
const attachmentPageSize = 32

func (s *Service) latestAttachment(ctx context.Context, tx *sql.Tx, state archive.State, thumbnail bool) (*archive.Object, *time.Time, error) {
	column, condition := "metadata_blob_id", "metadata_blob_id IS NOT NULL"
	if thumbnail {
		column, condition = "thumbnail_blob_id", "thumbnail_blob_id IS NOT NULL AND result='ok'"
	}
	query := "SELECT " + column + ",upstream_modified_at,observed_at,observation_id FROM mirror.observations WHERE " + condition +
		` AND project_id=$1 AND ($2::timestamptz IS NULL OR (observed_at,observation_id)<($2,$3))
 ORDER BY observed_at DESC,observation_id DESC LIMIT $4`
	var before *time.Time
	var beforeID int64
	for {
		rows, err := tx.QueryContext(ctx, query, state.ProjectID, before, beforeID, attachmentPageSize)
		if err != nil {
			return nil, nil, err
		}
		var ids []int64
		var modified []*time.Time
		for rows.Next() {
			var id int64
			var upstream *time.Time
			if err := rows.Scan(&id, &upstream, &before, &beforeID); err != nil {
				rows.Close()
				return nil, nil, err
			}
			ids, modified = append(ids, id), append(modified, upstream)
		}
		rows.Close()
		if err := rows.Err(); err != nil || len(ids) == 0 {
			return nil, nil, err
		}
		verified, err := s.repository.VerifiedObjectsByID(ctx, tx, state.RepoID, ids)
		if err != nil {
			return nil, nil, err
		}
		for i, id := range ids {
			if ref, ok := verified[id]; ok {
				return &archive.Object{SHA256: ref.SHA256, Size: ref.Size}, modified[i], nil
			}
		}
		if len(ids) < attachmentPageSize {
			return nil, nil, nil
		}
	}
}

type rowQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func publicationReceipt(ctx context.Context, q rowQueryer, publisher, key string) (int64, string, archive.PublicationReceipt, error) {
	record, found, err := lookupPublication(ctx, q, archive.PublicationKey{Publisher: publisher, ID: key})
	if err == nil && !found {
		err = sql.ErrNoRows
	}
	var receipt archive.PublicationReceipt
	if err == nil {
		err = json.Unmarshal(record.Receipt, &receipt)
	}
	return record.ProjectID, record.Digest, receipt, err
}

// CurrentVersions 一次读取版本、仓库对象和缺件，归还数据库连接后再检查物理对象。
func (s *Service) CurrentVersions(ctx context.Context, ids []int64) ([]archive.State, error) {
	objects, ok := s.repository.(*Objects)
	if !ok {
		return nil, ErrUnavailable
	}
	rows, err := s.db.QueryContext(ctx, `SELECT p.project_id,v.repo_id,v.version_id,v.complete,
 (SELECT upstream_modified_at FROM mirror.observations WHERE project_id=p.project_id AND version_id=v.version_id AND result='ok'
 ORDER BY observed_at DESC,observation_id DESC LIMIT 1),
 b.blob_id,b.object_key,b.byte_size,b.last_verified_at,
 (SELECT jsonb_agg(jsonb_build_object('md5ext',md5ext,'status',status) ORDER BY md5ext)
 FROM mirror.project_version_assets WHERE project_id=p.project_id AND version_id=v.version_id AND status<>'ok')
 FROM mirror.projects p JOIN mirror.project_versions v ON v.project_id=p.project_id AND v.version_id=p.current_version_id
 JOIN mirror.repository_commits c ON c.repo_id=v.repo_id AND c.commit_id=v.commit_id
 JOIN mirror.repository_objects r ON r.repo_id=v.repo_id AND r.sha256=v.version_id
 JOIN mirror.blobs b ON b.blob_id=r.blob_id AND b.verification_status='verified' AND b.storage_encoding='identity'
 WHERE p.project_id=ANY($1) AND (p.repo_id IS NULL OR p.repo_id=v.repo_id)
 AND EXISTS(SELECT FROM jsonb_to_recordset(c.files::jsonb) f(path text,sha256 text,size bigint)
 WHERE f.path IN ('project.json','project.sb2','project.sb','project.bin') AND f.sha256=v.version_id AND f.size=b.byte_size)`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := make([]archive.State, len(ids))
	positions := map[int64]int{}
	for i, id := range ids {
		positions[id] = i
		states[i] = archive.State{ProjectID: id, RepoID: RepoID(id)}
	}
	var targets []archive.ObjectCheckTarget
	var indexes []int
	var refs []indexedObject
	for rows.Next() {
		var id int64
		var repo string
		var obj indexedObject
		var v archive.PublishedVersion
		var missing []byte
		if err = rows.Scan(&id, &repo, &v.VersionID, &v.Complete, &v.Modified, &obj.id, &obj.key, &obj.size, &obj.verifiedAt, &missing); err != nil {
			return nil, err
		}
		if repo != RepoID(id) {
			return nil, ErrInvalidArgument
		}
		if len(missing) > 0 {
			if err = json.Unmarshal(missing, &v.Assets); err != nil {
				return nil, err
			}
		}
		v.Source.SHA256 = v.VersionID
		v.Source.Size = obj.size
		i := positions[id]
		states[i].Current = &v
		states[i].Exists = true
		targets = append(targets, archive.ObjectCheckTarget{Key: obj.key, Size: obj.size})
		refs = append(refs, obj)
		indexes = append(indexes, i)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	checked, err := objects.checkFirst(ctx, targets)
	if err != nil {
		return nil, err
	}
	for k, t := range targets {
		cause, found := checked[t]
		if !found {
			cause = objects.backend.Check(ctx, t.Key, t.Size)
		}
		if cause != nil {
			if err = objects.recordObjectFailure(ctx, refs[k], cause); err != nil {
				return nil, err
			}
			states[indexes[k]].Current = nil
		}
	}
	return states, nil
}
