package collection

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/goplus/rescratch/model"
)

func (p Postgres) projectState(ctx context.Context, project int64) (ProjectState, error) {
	var state ProjectState
	var files, assets []byte
	var version sql.NullString
	var thumbnail sql.NullString
	var thumbnailSize sql.NullInt64
	pending := model.PendingSourceRetry{ProjectID: project}
	var pendingRepo, pendingDigest sql.NullString
	var pendingTime sql.NullTime
	err := p.DB.QueryRowContext(ctx, `
		SELECT p.project_id IS NOT NULL,COALESCE(p.repo_id,''),COALESCE(v.commit_id,''),v.version_id,
		       COALESCE(v.format,''),cs.verified_modified_at,c.files,COALESCE(a.names,'[]'::jsonb),
		       b.content_hash,b.byte_size,CASE WHEN t.result='ok' AND t.error_code IS DISTINCT FROM 'THUMBNAIL_UNAVAILABLE'
		                                  THEN t.upstream_modified_at END,
		       pending.repo_id,pending.source_sha256,pending.observed_at,pending.modified
		FROM (SELECT $1::bigint AS project_id) target
		LEFT JOIN mirror.projects p USING (project_id)
		LEFT JOIN mirror.crawl_state cs ON cs.project_id=p.project_id
		LEFT JOIN mirror.project_versions v ON v.project_id=p.project_id AND v.version_id=p.current_version_id
		LEFT JOIN mirror.repository_commits c ON c.repo_id=v.repo_id AND c.commit_id=v.commit_id
		LEFT JOIN LATERAL (
			SELECT jsonb_agg(md5ext ORDER BY md5ext) AS names FROM mirror.project_version_assets
			WHERE project_id=v.project_id AND version_id=v.version_id
		) a ON true
		LEFT JOIN mirror.project_attribute_history h ON h.project_id=p.project_id AND h.valid_to IS NULL
		LEFT JOIN mirror.blobs b ON b.blob_id=h.thumbnail_blob_id AND b.verification_status='verified'
		LEFT JOIN mirror.observations t ON t.observation_id=h.thumbnail_observation_id
		LEFT JOIN mirror.pending_source_retries pending ON pending.project_id=target.project_id`, project).
		Scan(&state.Exists, &state.RepoID, &state.CommitID, &version, &state.Format, &state.VerifiedModified, &files, &assets,
			&thumbnail, &thumbnailSize, &state.ThumbnailModified,
			&pendingRepo, &pendingDigest, &pendingTime, &pending.Modified)
	if err != nil {
		return state, err
	}
	if pendingRepo.Valid {
		pending.RepoID, pending.SourceSHA256, pending.ObservedAt = pendingRepo.String, pendingDigest.String, pendingTime.Time
		state.Pending = &pending
	}
	if thumbnail.Valid {
		state.Thumbnail = Object{SHA256: thumbnail.String, Size: thumbnailSize.Int64}
	}
	if len(files) == 0 {
		return state, nil
	}
	if err := json.Unmarshal(assets, &state.Assets); err != nil {
		return state, err
	}
	var manifest []model.RepositoryFile
	if err := json.Unmarshal(files, &manifest); err != nil {
		return state, err
	}
	for _, entry := range manifest {
		file := File{Path: entry.Path, Object: Object{SHA256: entry.SHA256, Size: entry.Size}}
		state.Files = append(state.Files, file)
		if !assetName.MatchString(entry.Path) && entry.SHA256 == version.String {
			state.Source = file
		}
	}
	return state, nil
}

func updatePendingSource(ctx context.Context, tx *sql.Tx, project int64, result Result, commit *string) error {
	if result.KeepPendingSource {
		if !objectDigest.MatchString(result.Source.SHA256) {
			return errors.New("pending source requires a verified SHA-256")
		}
		// 同一时刻或迟到失败均保留已有待补源码。
		_, err := tx.ExecContext(ctx, `
			INSERT INTO mirror.pending_source_retries AS pending (project_id,repo_id,source_sha256,observed_at,modified)
			VALUES ($1,$2,$3,$4,$5) ON CONFLICT (project_id) DO UPDATE
			SET repo_id=EXCLUDED.repo_id,source_sha256=EXCLUDED.source_sha256,
			    observed_at=EXCLUDED.observed_at,modified=EXCLUDED.modified
			WHERE EXCLUDED.observed_at>pending.observed_at`,
			project, result.RepoID, result.Source.SHA256, result.ObservedAt, result.Modified)
		return err
	}
	if commit == nil {
		return nil
	}
	_, err := tx.ExecContext(ctx, `
		DELETE FROM mirror.pending_source_retries
		WHERE project_id=$1 AND repo_id=$2 AND source_sha256=$3 AND modified IS NOT DISTINCT FROM $4`,
		project, result.RepoID, result.Source.SHA256, result.Modified)
	return err
}
