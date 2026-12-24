package postgres

import (
	"context"
	"database/sql"
	"errors"

	"github.com/goplus/rescratch/internal/archive"
)

// Keep existing event IDs when inserting an out-of-order observation between two events.
const sourceTransitions = `WITH ordered AS (
 SELECT o.*,lag(version_id) OVER timeline AS prev, row_number() OVER(PARTITION BY version_id ORDER BY observed_at,observation_id) AS occurrence
 FROM mirror.observations o WHERE project_id=$1 AND result='ok' WINDOW timeline AS (ORDER BY observed_at,observation_id)
), changes AS (SELECT * FROM ordered WHERE prev IS DISTINCT FROM version_id)`

func updateCatalogHistory(ctx context.Context, tx *sql.Tx, id int64, p archive.ProjectPublication, r *archive.PublicationReceipt) error {
	if p.Source != nil {
		_, err := tx.ExecContext(ctx, sourceTransitions+`
 DELETE FROM mirror.version_history h WHERE h.project_id=$1 AND NOT EXISTS(SELECT 1 FROM changes WHERE observation_id=h.observation_id)`, id)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, sourceTransitions+`
 INSERT INTO mirror.version_history(project_id,version_id,previous_version_id,observed_at,upstream_modified_at,reason,observation_id)
 SELECT project_id,version_id,prev,observed_at,upstream_modified_at,CASE WHEN prev IS NULL THEN 'first_seen' WHEN occurrence>1 THEN 'content_reverted' ELSE 'content_changed' END,observation_id FROM changes
 ON CONFLICT(observation_id) DO UPDATE SET previous_version_id=excluded.previous_version_id,reason=excluded.reason`, id)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE mirror.projects SET current_version_id=(SELECT version_id FROM mirror.observations WHERE project_id=$1 AND result='ok' ORDER BY observed_at DESC,observation_id DESC LIMIT 1) WHERE project_id=$1`, id)
		if err != nil {
			return err
		}
		err = tx.QueryRowContext(ctx, `SELECT history_id FROM mirror.version_history WHERE observation_id=$1`, r.ObservationID).Scan(&r.HistoryID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
	}
	if p.Metadata != nil {
		_, err := tx.ExecContext(ctx, `UPDATE mirror.projects p SET title=a->>'title',description=a->>'description',instructions=a->>'instructions',
 author_username=a#>>'{author,username}',author_user_id=(a#>>'{author,id}')::bigint,created_at=(a#>>'{history,created}')::timestamptz,
 shared_at=(a#>>'{history,shared}')::timestamptz,remix_parent_id=nullif((a#>>'{remix,parent}')::bigint,$1),remix_root_id=nullif((a#>>'{remix,root}')::bigint,$1)
 FROM (SELECT attributes a,observed_at,observation_id FROM mirror.observations WHERE project_id=$1 AND attributes IS NOT NULL ORDER BY observed_at DESC,observation_id DESC LIMIT 1) latest WHERE p.project_id=$1 AND NOT EXISTS (
 SELECT 1 FROM mirror.project_attribute_history h JOIN mirror.observations o ON o.observation_id=h.source_observation_id
 WHERE h.project_id=$1 AND o.attributes IS NULL AND (h.valid_from,h.source_observation_id)>(latest.observed_at,latest.observation_id)) AND NOT EXISTS (
 SELECT 1 FROM mirror.observations o WHERE o.project_id=$1 AND o.attributes IS NULL AND o.metadata_blob_id IS NOT NULL
 AND (o.observed_at,o.observation_id)>(latest.observed_at,latest.observation_id))`, id)
		if err != nil {
			return err
		}
		legacy, err := resetHistory(ctx, tx, id, "mirror.project_attribute_history", "attributes")
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `WITH old AS (SELECT * FROM jsonb_populate_recordset(NULL::mirror.project_attribute_history,$2::jsonb)), facts AS (
 SELECT observed_at,observation_id,attributes,thumbnail_blob_id,error_code,result FROM mirror.observations WHERE project_id=$1 AND attributes IS NOT NULL
 UNION ALL SELECT h.valid_from,h.source_observation_id,jsonb_build_object('title',h.title,'description',h.description,'instructions',h.instructions),h.thumbnail_blob_id,NULL,NULL
 FROM old h
), groups AS (
 SELECT *,count(*) FILTER (WHERE thumbnail_blob_id IS NOT NULL OR (result IS DISTINCT FROM 'metadata' AND error_code IS DISTINCT FROM 'THUMBNAIL_UNAVAILABLE'))
 OVER (ORDER BY observed_at,observation_id) AS cover_group FROM facts
), covers AS (
 SELECT observed_at,observation_id,attributes,first_value(thumbnail_blob_id)
 OVER (PARTITION BY cover_group ORDER BY observed_at,observation_id) AS thumbnail_blob_id FROM groups
), daily AS (SELECT DISTINCT ON(observed_at) *,jsonb_build_array(attributes->'title',attributes->'description',attributes->'instructions',thumbnail_blob_id) AS value
 FROM covers ORDER BY observed_at,observation_id DESC),
 ordered AS (SELECT *,lag(value) OVER (ORDER BY observed_at) prev FROM daily)
 INSERT INTO mirror.project_attribute_history(project_id,valid_from,valid_to,title,description,instructions,thumbnail_blob_id,metadata_hash,source_observation_id)
 SELECT $1,observed_at,lead(observed_at) OVER(ORDER BY observed_at),attributes->>'title',attributes->>'description',attributes->>'instructions',thumbnail_blob_id,
 encode(sha256(convert_to(value::text,'UTF8')),'hex'),observation_id FROM ordered WHERE prev IS DISTINCT FROM value`, id, legacy)
		if err != nil {
			return err
		}
	}
	if p.Metrics != nil {
		legacy, err := resetHistory(ctx, tx, id, "mirror.project_metric_history", "metrics")
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `WITH old AS (SELECT * FROM jsonb_populate_recordset(NULL::mirror.project_metric_history,$2::jsonb)), facts AS (
 SELECT observed_at,observation_id,metrics FROM mirror.observations WHERE project_id=$1 AND metrics IS NOT NULL
 UNION ALL SELECT h.valid_from,h.source_observation_id,jsonb_build_object('views',h.views,'loves',h.loves,'favorites',h.favorites,'remixes',h.remixes,'comments',h.comments)
 FROM old h
), samples AS (SELECT DISTINCT ON(observed_at) * FROM facts ORDER BY observed_at,observation_id DESC), ordered AS (SELECT *,lag(metrics) OVER(ORDER BY observed_at) prev FROM samples)
 INSERT INTO mirror.project_metric_history(project_id,valid_from,valid_to,views,loves,favorites,remixes,comments,source_observation_id)
 SELECT $1,observed_at,lead(observed_at) OVER(ORDER BY observed_at),(metrics->>'views')::bigint,(metrics->>'loves')::bigint,
 (metrics->>'favorites')::bigint,(metrics->>'remixes')::bigint,(metrics->>'comments')::bigint,observation_id FROM ordered WHERE metrics IS DISTINCT FROM prev`, id, legacy)
		if err != nil {
			return err
		}
	}
	if p.RawMetadata != nil {
		_, err := tx.ExecContext(ctx, `INSERT INTO mirror.raw_metadata_snapshots(project_id,observed_at,blob_id,metadata_hash,source_observation_id)
 SELECT project_id,observed_at,metadata_blob_id,$2,observation_id FROM mirror.observations WHERE observation_id=$1`, r.ObservationID, p.RawMetadata.SHA256)
		return err
	}
	return nil
}

// Pre-split observations have no embedded facts. Keep their original samples when rebuilding the timeline.
func resetHistory(ctx context.Context, tx *sql.Tx, id int64, table, field string) (string, error) {
	var legacy string
	err := tx.QueryRowContext(ctx, "SELECT coalesce(jsonb_agg(h),'[]'::jsonb) FROM "+table+" h JOIN mirror.observations o ON o.observation_id=h.source_observation_id WHERE h.project_id=$1 AND o."+field+" IS NULL", id).Scan(&legacy)
	if err != nil {
		return "", err
	}
	_, err = tx.ExecContext(ctx, "DELETE FROM "+table+" WHERE project_id=$1", id)
	return legacy, err
}
