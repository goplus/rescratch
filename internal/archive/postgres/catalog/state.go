package catalog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
)

const RepoPrefix = archive.ProjectRepoPrefix

func RepoID(id int64) string { return archive.ProjectRepoID(id) }

func (s *Service) ProjectState(ctx context.Context, id int64) (archiveapi.State, error) {
	// Catalog facts and Storage refs must all describe the same publication.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return archiveapi.State{}, err
	}
	defer tx.Rollback()
	state := archiveapi.State{ProjectID: id, RepoID: RepoID(id)}
	err = tx.QueryRowContext(ctx, `SELECT coalesce(repo_id,$2), status, last_observed_at FROM mirror.projects WHERE project_id=$1`,
		id, state.RepoID).Scan(&state.RepoID, &state.Status, &state.LastObservedAt)
	switch {
	case err == nil:
		state.Exists = true
	case !errors.Is(err, sql.ErrNoRows):
		return archiveapi.State{}, err
	}
	if state.RepoID != RepoID(id) {
		return archiveapi.State{}, storage.ErrInvalidArgument
	}
	state.Head, err = s.repository.HeadInTx(ctx, tx, state.RepoID, false)
	if err != nil && !errors.Is(err, storage.ErrRepoNotFound) {
		return archiveapi.State{}, err
	}
	if state.Exists {
		state.Current, err = s.currentVersion(ctx, tx, id)
		if err != nil {
			return archiveapi.State{}, err
		}
		state.Thumbnail, state.ThumbnailModified, err = s.latestAttachment(ctx, tx, state, true)
		if err != nil {
			return archiveapi.State{}, err
		}
		state.RawMetadata, _, err = s.latestAttachment(ctx, tx, state, false)
		if err != nil {
			return archiveapi.State{}, err
		}
	}
	return state, tx.Commit()
}

func (s *Service) currentVersion(ctx context.Context, tx *sql.Tx, id int64) (*archiveapi.Version, error) {
	var version archiveapi.Version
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
	objects := make(map[string]archiveapi.RepositoryFile, len(version.Files))
	for _, file := range version.Files {
		objects[file.Path] = file
		if file.SHA256 == version.VersionID && version.Source.Path == "" {
			switch file.Path {
			case "project.json", "project.sb2", "project.sb", "project.bin":
				version.Source.RepositoryFile = file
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
	version.Assets = []archiveapi.Asset{}
	for rows.Next() {
		var asset archiveapi.Asset
		if err := rows.Scan(&asset.MD5Ext, &asset.Status); err != nil {
			return nil, err
		}
		if obj, ok := objects[asset.MD5Ext]; ok {
			asset.Object = &archiveapi.Object{SHA256: obj.SHA256, Size: obj.Size}
		}
		version.Assets = append(version.Assets, asset)
	}
	return &version, rows.Err()
}

// latestAttachment reads only a bounded window of candidates at a time. Checking
// the two kinds separately avoids walking all thumbnails if metadata is absent.
const attachmentPageSize = 32

func (s *Service) latestAttachment(ctx context.Context, tx *sql.Tx, state archiveapi.State, thumbnail bool) (*archiveapi.Object, *time.Time, error) {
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
				return &archiveapi.Object{SHA256: ref.SHA256, Size: ref.Size}, modified[i], nil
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

func publicationReceipt(ctx context.Context, q rowQueryer, publisher, key string) (int64, string, archiveapi.Receipt, error) {
	record, found, err := lookupPublication(ctx, q, archive.PublicationKey{Publisher: publisher, ID: key})
	if err == nil && !found {
		err = sql.ErrNoRows
	}
	var receipt archiveapi.Receipt
	if err == nil {
		err = json.Unmarshal(record.Receipt, &receipt)
	}
	return record.ProjectID, record.Digest, receipt, err
}
