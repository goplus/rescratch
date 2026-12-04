package collection

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/model"
)

func writePublication(ctx context.Context, tx *sql.Tx, run uuid.UUID, project int64, result Result, commit *string) (*int64, error) {
	var repo, version *string
	var source, thumbnail *int64
	var metadata metadataSnapshot
	if len(result.Metadata) > 0 {
		if err := json.Unmarshal(result.Metadata, &metadata); err != nil {
			return nil, err
		}
	}
	if commit != nil {
		repo, version = &result.RepoID, &result.Source.SHA256
		_, err := tx.ExecContext(ctx, `
			INSERT INTO mirror.projects AS p (project_id,repo_id,status_since,first_seen_at,last_observed_at)
			VALUES ($1,$2,$3,$3,$3) ON CONFLICT (project_id) DO UPDATE
			SET repo_id=COALESCE(p.repo_id,EXCLUDED.repo_id),first_seen_at=LEAST(p.first_seen_at,EXCLUDED.first_seen_at)`,
			project, repo, result.ObservedAt)
		if err != nil {
			return nil, err
		}
		var blob int64
		err = tx.QueryRowContext(ctx, `
			SELECT blob_id FROM mirror.repository_objects WHERE repo_id=$1 AND sha256=$2`, repo, version).Scan(&blob)
		if err != nil {
			return nil, err
		}
		source = &blob
		if err := publishVersion(ctx, tx, project, result, *commit, blob); err != nil {
			return nil, err
		}
	}
	if result.Thumbnail.SHA256 != "" {
		var blob int64
		err := tx.QueryRowContext(ctx, `
			SELECT blob_id FROM mirror.blobs WHERE blob_kind='thumbnail' AND hash_algorithm='sha256'
			  AND content_hash=$1 AND byte_size=$2 AND verification_status='verified'`,
			result.Thumbnail.SHA256, result.Thumbnail.Size).Scan(&blob)
		if err == nil {
			thumbnail = &blob
		} else if !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
	}

	outcome := "error"
	if commit != nil {
		// 缩略图失败只影响轮次结算，成功归档的源码仍参与历史和水位计算。
		outcome = "ok"
	} else if result.Gone {
		outcome = "gone"
	}
	var observation int64
	var newest, latestSource, sameCurrentVersion bool
	var snapshot *string
	if metadata.Public != nil && *metadata.Public {
		encoded, err := json.Marshal(map[string]any{
			"title": metadata.Title, "description": metadata.Description, "instructions": metadata.Instructions,
			"stats": metadata.Stats,
		})
		if err != nil {
			return nil, err
		}
		value := string(encoded)
		snapshot = &value
	}
	err := tx.QueryRowContext(ctx, `
		WITH inserted AS (
			INSERT INTO mirror.observations (project_id,run_id,observed_at,result,project_blob_id,version_id,
			                                upstream_modified_at,error_code,repo_id,commit_id,metadata_snapshot,thumbnail_blob_id,
			                                request_count,response_bytes)
			SELECT project_id,$2,$3,$4,$5,$6,$7,NULLIF($8,''),$9,$10,
			       $11,$12,
			       (SELECT count(*) FROM mirror.request_attempts WHERE run_id=$2 AND project_id=$1),
			       (SELECT COALESCE(sum(response_bytes),0) FROM mirror.request_attempts WHERE run_id=$2 AND project_id=$1)
			FROM mirror.projects WHERE project_id=$1 RETURNING observation_id,observed_at
		)
		SELECT observation_id,
			NOT EXISTS (SELECT 1 FROM mirror.observations WHERE project_id=$1 AND observed_at>inserted.observed_at),
			NOT EXISTS (SELECT 1 FROM mirror.observations WHERE project_id=$1 AND result='ok'
			            AND (observed_at,observation_id)>(inserted.observed_at,inserted.observation_id)),
			EXISTS (SELECT 1 FROM mirror.projects WHERE project_id=$1 AND current_version_id=$6)
		FROM inserted`, project, run, result.ObservedAt, outcome, source, version, result.Modified, result.ErrorCode, repo, commit, snapshot, thumbnail).
		Scan(&observation, &newest, &latestSource, &sameCurrentVersion)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if commit != nil && !(newest && latestSource && sameCurrentVersion) {
		if err := rebuildVersionHistory(ctx, tx, project); err != nil {
			return nil, err
		}
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO mirror.crawl_state AS cs (project_id,last_checked_at,verified_modified_at,last_file_verified_at,fail_count)
		VALUES ($1,$2::timestamptz,CASE WHEN $3 THEN $4::timestamptz END,CASE WHEN $3 THEN $2::timestamptz END,CASE WHEN $5 THEN 1 ELSE 0 END)
		ON CONFLICT (project_id) DO UPDATE SET
		  last_checked_at=GREATEST(cs.last_checked_at,EXCLUDED.last_checked_at),
		  verified_modified_at=CASE WHEN EXCLUDED.last_file_verified_at IS NOT NULL AND
		    (cs.last_file_verified_at IS NULL OR EXCLUDED.last_file_verified_at>=cs.last_file_verified_at)
		    THEN EXCLUDED.verified_modified_at ELSE cs.verified_modified_at END,
		  last_file_verified_at=GREATEST(cs.last_file_verified_at,EXCLUDED.last_file_verified_at),
		  fail_count=CASE WHEN $6 THEN CASE WHEN $5 THEN cs.fail_count+1 ELSE 0 END ELSE cs.fail_count END,
		  updated_at=NOW()`, project, result.ObservedAt, commit != nil && latestSource, result.Modified,
		result.Status == model.CollectionResultFailed, newest); err != nil {
		return nil, fmt.Errorf("update crawl state: %w", err)
	}
	if newest {
		if err := publishProjectFields(ctx, tx, project, observation, result, metadata, thumbnail); err != nil {
			return nil, fmt.Errorf("update project fields: %w", err)
		}
	} else if snapshot != nil {
		if err := rebuildProjectFieldHistory(ctx, tx, project); err != nil {
			return nil, fmt.Errorf("rebuild project field history: %w", err)
		}
	}
	return &observation, nil
}

func publishVersion(ctx context.Context, tx *sql.Tx, project int64, result Result, commit string, source int64) error {
	version := result.Source.SHA256
	format := result.Format
	if format == "" {
		format = projectFormat(result.Source.Path, nil)
	}
	var incomplete *string
	if !result.FilesComplete {
		reason := "missing_assets"
		incomplete = &reason
	}
	var advanced bool
	// 只有新清单包含旧清单的每个路径、摘要和大小，才替换该版本的可用映射。
	err := tx.QueryRowContext(ctx, `
		INSERT INTO mirror.project_versions AS v
		    (project_id,version_id,format,byte_size,project_blob_id,first_seen_at,asset_count,missing_asset_count,
		     complete,incomplete_reason,repo_id,commit_id)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
		ON CONFLICT (project_id,version_id) DO UPDATE SET
		    first_seen_at=LEAST(v.first_seen_at,EXCLUDED.first_seen_at),
		    project_blob_id=EXCLUDED.project_blob_id,asset_count=EXCLUDED.asset_count,
		    missing_asset_count=EXCLUDED.missing_asset_count,complete=EXCLUDED.complete,
		    incomplete_reason=EXCLUDED.incomplete_reason,repo_id=EXCLUDED.repo_id,commit_id=EXCLUDED.commit_id
		WHERE v.commit_id IS NULL OR
		    (SELECT files FROM mirror.repository_commits WHERE repo_id=EXCLUDED.repo_id AND commit_id=EXCLUDED.commit_id)
		    @> (SELECT files FROM mirror.repository_commits WHERE repo_id=v.repo_id AND commit_id=v.commit_id)
		RETURNING true`, project, version, format, result.Source.Size, source, result.ObservedAt,
		len(result.Assets), len(result.Missing), result.FilesComplete, incomplete, result.RepoID, commit).Scan(&advanced)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, `
			UPDATE mirror.project_versions SET first_seen_at=LEAST(first_seen_at,$3) WHERE project_id=$1 AND version_id=$2`,
			project, version, result.ObservedAt)
		return err
	}
	if err != nil {
		return err
	}
	type reference struct {
		Name   string `json:"name"`
		Digest string `json:"digest,omitempty"`
		Status string `json:"status"`
	}
	files := make(map[string]string, len(result.Files))
	for _, file := range result.Files {
		files[file.Path] = file.SHA256
	}
	missing := make(map[string]model.MissingAssetReason, len(result.Missing))
	for _, asset := range result.Missing {
		missing[asset.MD5Ext] = asset.Reason
	}
	refs := make([]reference, 0, len(result.Assets))
	for _, name := range result.Assets {
		status := "ok"
		if reason := missing[name]; reason != "" {
			status = string(reason)
		}
		refs = append(refs, reference{name, files[name], status})
	}
	raw, err := json.Marshal(refs)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		WITH refs AS (SELECT * FROM jsonb_to_recordset($5::jsonb) AS r(name text,digest text,status text)),
		updated_assets AS (
			INSERT INTO mirror.assets AS a
				(md5ext,asset_id,data_format,blob_id,content_sha256,status,first_seen_at,last_seen_at,last_checked_at)
			SELECT name,split_part(name,'.',1),split_part(name,'.',2),o.blob_id,r.digest,
			       CASE WHEN r.status='ok' THEN 'verified' ELSE r.status END,$4,$4,$4
			FROM refs r LEFT JOIN mirror.repository_objects o ON o.repo_id=$3 AND o.sha256=r.digest
			ON CONFLICT (md5ext) DO UPDATE SET
				blob_id=COALESCE(EXCLUDED.blob_id,a.blob_id),content_sha256=COALESCE(EXCLUDED.content_sha256,a.content_sha256),
				status=CASE WHEN EXCLUDED.blob_id IS NULL AND a.blob_id IS NOT NULL THEN a.status ELSE EXCLUDED.status END,
				first_seen_at=LEAST(a.first_seen_at,EXCLUDED.first_seen_at),last_seen_at=GREATEST(a.last_seen_at,EXCLUDED.last_seen_at),
				last_checked_at=GREATEST(a.last_checked_at,EXCLUDED.last_checked_at)
			WHERE (a.blob_id,a.content_sha256,a.status,a.first_seen_at,a.last_seen_at,a.last_checked_at)
			    IS DISTINCT FROM
			      (COALESCE(EXCLUDED.blob_id,a.blob_id),COALESCE(EXCLUDED.content_sha256,a.content_sha256),
			       CASE WHEN EXCLUDED.blob_id IS NULL AND a.blob_id IS NOT NULL THEN a.status ELSE EXCLUDED.status END,
			       LEAST(a.first_seen_at,EXCLUDED.first_seen_at),GREATEST(a.last_seen_at,EXCLUDED.last_seen_at),
			       GREATEST(a.last_checked_at,EXCLUDED.last_checked_at))
		)
		INSERT INTO mirror.project_version_assets AS va (project_id,version_id,md5ext,status,first_seen_at,last_checked_at)
		SELECT $1,$2,r.name,r.status,$4,$4 FROM refs r
		ON CONFLICT (project_id,version_id,md5ext) DO UPDATE SET
			status=EXCLUDED.status,first_seen_at=LEAST(va.first_seen_at,EXCLUDED.first_seen_at),
			last_checked_at=GREATEST(va.last_checked_at,EXCLUDED.last_checked_at)
		WHERE (va.status,va.first_seen_at,va.last_checked_at) IS DISTINCT FROM
		      (EXCLUDED.status,LEAST(va.first_seen_at,EXCLUDED.first_seen_at),GREATEST(va.last_checked_at,EXCLUDED.last_checked_at))`,
		project, version, result.RepoID, result.ObservedAt, string(raw))
	return err
}

func rebuildVersionHistory(ctx context.Context, tx *sql.Tx, project int64) error {
	// 按触发观察更新仍存在的切换，保留其 history_id。归并掉的事件从列表和详情退出。
	_, err := tx.ExecContext(ctx, `
		WITH ordered AS (
			SELECT observation_id,observed_at,version_id,upstream_modified_at,
			       lag(version_id) OVER timeline AS previous,
			       row_number() OVER (PARTITION BY version_id ORDER BY observed_at,observation_id) AS seen
			FROM mirror.observations WHERE project_id=$1 AND result='ok'
			WINDOW timeline AS (ORDER BY observed_at,observation_id)
		), switches AS (
			SELECT *,CASE WHEN previous IS NULL THEN 'first_seen' WHEN seen>1 THEN 'content_reverted'
			              ELSE 'content_changed' END AS reason
			FROM ordered WHERE version_id IS DISTINCT FROM previous
		), pruned AS (
			DELETE FROM mirror.version_history h WHERE project_id=$1
			  AND NOT EXISTS (SELECT 1 FROM switches s WHERE s.observation_id=h.observation_id)
		), saved AS (
			INSERT INTO mirror.version_history AS h
			  (project_id,version_id,previous_version_id,observed_at,upstream_modified_at,reason,observation_id)
			SELECT $1,s.version_id,s.previous,s.observed_at,s.upstream_modified_at,s.reason,s.observation_id
			FROM switches s LEFT JOIN mirror.version_history old USING (observation_id)
			WHERE old.observation_id IS NULL OR (old.previous_version_id,old.reason) IS DISTINCT FROM (s.previous,s.reason)
			ORDER BY s.observed_at,s.observation_id
			ON CONFLICT (observation_id) DO UPDATE SET previous_version_id=EXCLUDED.previous_version_id,reason=EXCLUDED.reason
		)
		UPDATE mirror.projects SET current_version_id=(
			SELECT version_id FROM ordered ORDER BY observed_at DESC,observation_id DESC LIMIT 1
		),updated_at_db=NOW() WHERE project_id=$1`, project)
	return err
}
