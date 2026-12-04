package collection

import (
	"context"
	"database/sql"
)

func rebuildProjectFieldHistory(ctx context.Context, tx *sql.Tx, project int64) error {
	// 旧库只有区间边界可恢复。将它们和逐观察事实一起按业务时间排序。
	_, err := tx.ExecContext(ctx, `
		WITH observed AS MATERIALIZED (
			SELECT observation_id,observed_at,thumbnail_blob_id,metadata_snapshot
			FROM mirror.observations WHERE project_id=$1 AND metadata_snapshot IS NOT NULL
		), facts AS (
			SELECT 'attributes' AS kind, observation_id, observed_at,
			       jsonb_build_array(metadata_snapshot->'title',metadata_snapshot->'description',metadata_snapshot->'instructions') AS value,
			       thumbnail_blob_id, CASE WHEN thumbnail_blob_id IS NOT NULL THEN observation_id END AS verification,
			       false AS legacy
			FROM observed
			UNION ALL
			SELECT 'metrics',observation_id,observed_at,
			       jsonb_build_array(metadata_snapshot#>'{stats,views}',metadata_snapshot#>'{stats,loves}',
			                         metadata_snapshot#>'{stats,favorites}',metadata_snapshot#>'{stats,remixes}',metadata_snapshot#>'{stats,comments}'),
			       NULL,NULL,false FROM observed
			UNION ALL
			SELECT 'attributes',source_observation_id,valid_from,jsonb_build_array(title,description,instructions),
			       thumbnail_blob_id,thumbnail_observation_id,true
			FROM mirror.project_attribute_history a WHERE project_id=$1
			  AND NOT EXISTS (SELECT 1 FROM observed o WHERE o.observation_id=a.source_observation_id)
			UNION ALL
			SELECT 'metrics',source_observation_id,valid_from,jsonb_build_array(views,loves,favorites,remixes,comments),
			       NULL,NULL,true
			FROM mirror.project_metric_history m WHERE project_id=$1
			  AND NOT EXISTS (SELECT 1 FROM observed o WHERE o.observation_id=m.source_observation_id)
		), ranked AS (
			SELECT *, count(thumbnail_blob_id) OVER timeline AS thumbnail_group,
			       row_number() OVER (PARTITION BY kind,observed_at ORDER BY observation_id DESC) AS at_rank
			FROM facts
			WINDOW timeline AS (PARTITION BY kind ORDER BY observed_at,observation_id)
		), filled AS (
			SELECT *, max(thumbnail_blob_id) OVER thumbnail AS effective_thumbnail,
			       max(verification) OVER thumbnail AS effective_verification
			FROM ranked
			WINDOW thumbnail AS (PARTITION BY kind,thumbnail_group)
		), compared AS (
			SELECT *, lag(value) OVER timeline AS prior_value,
			       lag(effective_thumbnail) OVER timeline AS prior_thumbnail,
			       bool_or(value <> '[null,null,null,null,null]'::jsonb) OVER timeline AS has_metrics
			FROM filled WHERE at_rank=1
			WINDOW timeline AS (PARTITION BY kind ORDER BY observed_at)
		), ranges AS MATERIALIZED (
			SELECT *, lead(observed_at) OVER (PARTITION BY kind ORDER BY observed_at) AS valid_to
			FROM compared
			WHERE (kind='attributes' OR has_metrics OR legacy)
			  AND (legacy OR value IS DISTINCT FROM prior_value OR effective_thumbnail IS DISTINCT FROM prior_thumbnail)
		), removed_attributes AS (
			DELETE FROM mirror.project_attribute_history WHERE project_id=$1 RETURNING 1
		), removed_metrics AS (
			DELETE FROM mirror.project_metric_history WHERE project_id=$1 RETURNING 1
		), attributes AS (
			INSERT INTO mirror.project_attribute_history
				(project_id,source_observation_id,valid_from,valid_to,title,description,instructions,metadata_hash,thumbnail_blob_id,thumbnail_observation_id)
			SELECT $1,r.observation_id,r.observed_at,r.valid_to,r.value->>0,r.value->>1,r.value->>2,
			       encode(sha256(convert_to(r.value::text,'UTF8')),'hex'),r.effective_thumbnail,v.effective_verification
			FROM ranges r CROSS JOIN (SELECT count(*) FROM removed_attributes) removed
			JOIN LATERAL (
				SELECT effective_verification FROM filled f WHERE f.kind='attributes' AND f.at_rank=1
				  AND f.observed_at>=r.observed_at AND (r.valid_to IS NULL OR f.observed_at<r.valid_to)
				ORDER BY f.observed_at DESC LIMIT 1
			) v ON true
			WHERE r.kind='attributes'
		)
		INSERT INTO mirror.project_metric_history
			(project_id,source_observation_id,valid_from,valid_to,views,loves,favorites,remixes,comments)
		SELECT $1,observation_id,observed_at,valid_to,(value->>0)::bigint,(value->>1)::bigint,
		       (value->>2)::bigint,(value->>3)::bigint,(value->>4)::bigint
		FROM ranges CROSS JOIN (SELECT count(*) FROM removed_metrics) removed WHERE kind='metrics'`, project)
	return err
}
