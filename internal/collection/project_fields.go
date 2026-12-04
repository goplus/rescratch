package collection

import (
	"context"
	"database/sql"
	"encoding/json"

	"github.com/goplus/rescratch/model"
)

func publishProjectFields(ctx context.Context, tx *sql.Tx, project, observation int64, result Result, metadata metadataSnapshot, thumbnail *int64) error {
	if metadata.Public == nil {
		var status model.ProjectStatus
		switch {
		case result.Gone:
			status = model.ProjectStatusGone
		case result.Status == model.CollectionResultFailed:
			status = model.ProjectStatusError
		}
		_, err := tx.ExecContext(ctx, `
			UPDATE mirror.projects SET last_observed_at=GREATEST(last_observed_at,$2),
				status_since=CASE WHEN status<>NULLIF($3,'') THEN $2 ELSE status_since END,
				status=COALESCE(NULLIF($3,''),status),updated_at_db=NOW()
			WHERE project_id=$1`, project, result.ObservedAt, status)
		return err
	}
	var parent, root *int64
	if metadata.Remix != nil {
		parent, root = metadata.Remix.Parent, metadata.Remix.Root
	}
	_, err := tx.ExecContext(ctx, `
		UPDATE mirror.projects SET title=$3,description=$4,instructions=$5,author_user_id=$6,author_username=$7,
			created_at=$8,shared_at=$9,remix_parent_id=NULLIF($10,project_id),remix_root_id=NULLIF($11,project_id),
			last_observed_at=GREATEST(last_observed_at,$2),status_since=CASE WHEN status<>'active' THEN $2 ELSE status_since END,
			status='active',updated_at_db=NOW() WHERE project_id=$1`,
		project, result.ObservedAt, metadata.Title, metadata.Description, metadata.Instructions,
		metadata.Author.ID, metadata.Author.Username, metadata.History.Created, metadata.History.Shared, parent, root)
	if err != nil {
		return err
	}
	// 同时间的后一条观察覆盖属性区间起点，避免产生零长度区间。
	_, err = tx.ExecContext(ctx, `
		WITH previous AS (
			SELECT * FROM mirror.project_attribute_history WHERE project_id=$1 AND valid_to IS NULL
		), changed AS (
			SELECT COALESCE($7::bigint,(SELECT thumbnail_blob_id FROM previous)) AS thumbnail,
			       CASE WHEN $7 IS NOT NULL THEN $2::bigint ELSE (SELECT thumbnail_observation_id FROM previous) END AS verification,
			       encode(sha256(convert_to(jsonb_build_array($4::text,$5::text,$6::text)::text,'UTF8')),'hex') AS hash
			WHERE NOT EXISTS (
				SELECT 1 FROM previous WHERE (title,description,instructions) IS NOT DISTINCT FROM ($4,$5,$6)
				  AND ($7 IS NULL OR thumbnail_blob_id=$7)
			)
		), closed AS (
			UPDATE mirror.project_attribute_history SET valid_to=$3 WHERE attribute_id=(SELECT attribute_id FROM previous)
			  AND valid_from<$3 AND EXISTS (SELECT 1 FROM changed) RETURNING attribute_id
		), corrected AS (
			UPDATE mirror.project_attribute_history SET title=$4,description=$5,instructions=$6,metadata_hash=changed.hash,
				thumbnail_blob_id=changed.thumbnail,source_observation_id=$2,thumbnail_observation_id=changed.verification FROM changed
			WHERE attribute_id=(SELECT attribute_id FROM previous) AND valid_from=$3 RETURNING attribute_id
		)
		INSERT INTO mirror.project_attribute_history
			(project_id,source_observation_id,valid_from,title,description,instructions,metadata_hash,thumbnail_blob_id,thumbnail_observation_id)
		SELECT $1,$2,$3,$4,$5,$6,hash,thumbnail,verification FROM changed
		WHERE NOT EXISTS (SELECT 1 FROM corrected)
		  AND (NOT EXISTS (SELECT 1 FROM previous) OR EXISTS (SELECT 1 FROM closed))`,
		project, observation, result.ObservedAt, metadata.Title, metadata.Description, metadata.Instructions, thumbnail)
	if err != nil {
		return err
	}
	if thumbnail != nil {
		// 内容未变的缩略图仍以本次成功验证时的 modified 为复用依据。
		if _, err = tx.ExecContext(ctx, `
			UPDATE mirror.project_attribute_history SET thumbnail_observation_id=$2
			WHERE project_id=$1 AND valid_to IS NULL AND thumbnail_blob_id=$3`, project, observation, thumbnail); err != nil {
			return err
		}
	}
	stats := metadata.Stats
	_, err = tx.ExecContext(ctx, `
		WITH previous AS (
			SELECT * FROM mirror.project_metric_history WHERE project_id=$1 AND valid_to IS NULL
		), changed AS (
			SELECT true WHERE NOT EXISTS (
				SELECT 1 FROM previous WHERE (views,loves,favorites,remixes,comments)
					IS NOT DISTINCT FROM ($4::bigint,$5::bigint,$6::bigint,$7::bigint,$8::bigint)
			) AND ($4 IS NOT NULL OR $5 IS NOT NULL OR $6 IS NOT NULL OR $7 IS NOT NULL OR $8 IS NOT NULL
			       OR EXISTS (SELECT 1 FROM previous))
		), closed AS (
			UPDATE mirror.project_metric_history SET valid_to=$3 WHERE metric_id=(SELECT metric_id FROM previous)
			  AND valid_from<$3 AND EXISTS (SELECT 1 FROM changed) RETURNING metric_id
		), corrected AS (
			UPDATE mirror.project_metric_history SET views=$4,loves=$5,favorites=$6,remixes=$7,comments=$8,
				source_observation_id=$2 WHERE metric_id=(SELECT metric_id FROM previous)
				AND valid_from=$3 AND EXISTS (SELECT 1 FROM changed) RETURNING metric_id
		)
		INSERT INTO mirror.project_metric_history
			(project_id,source_observation_id,valid_from,views,loves,favorites,remixes,comments)
		SELECT $1,$2,$3,$4,$5,$6,$7,$8 FROM changed WHERE NOT EXISTS (SELECT 1 FROM corrected)
			AND (NOT EXISTS (SELECT 1 FROM previous) OR EXISTS (SELECT 1 FROM closed))`,
		project, observation, result.ObservedAt, stats.Views, stats.Loves, stats.Favorites, stats.Remixes, stats.Comments)
	return err
}

func projectFormat(path string, data []byte) model.ProjectFormat {
	switch path {
	case "project.json":
		var header struct {
			Targets json.RawMessage `json:"targets"`
		}
		if json.Unmarshal(data, &header) == nil && len(header.Targets) != 0 && string(header.Targets) != "null" {
			return model.ProjectFormatScratch3JSON
		}
		if len(data) == 0 {
			return model.ProjectFormatScratch3JSON
		}
		return model.ProjectFormatScratch2JSON
	case "project.sb2":
		return model.ProjectFormatSB2Zip
	case "project.sb":
		return model.ProjectFormatScratch1
	default:
		return model.ProjectFormatUnknown
	}
}
