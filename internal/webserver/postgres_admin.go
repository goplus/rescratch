package webserver

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	api "github.com/goplus/rescratch/api/web"
)

const runSummaryProjection = `SELECT jsonb_strip_nulls(jsonb_build_object(
 'runId',r.run_id,'configSha256',r.config_sha256,'configuredProjectCount',r.configured_project_count,
 'status',r.status,'startedAt',r.started_at,'finishedAt',r.finished_at,'throttleCount',r.throttle_count,'pauseCount',r.pause_count,
 'pendingCount',c.pending,'collectingCount',c.collecting,'completeCount',c.complete,'partialCount',c.partial,
 'inaccessibleCount',c.inaccessible,'failedCount',c.failed,
 'controlEvents',COALESCE((SELECT jsonb_agg(jsonb_build_object('at',e->'at','action',e->'action','reason',e->'reason',
 'previousRps',e->'previous_rps','newRps',e->'new_rps') ORDER BY ord)
 FROM jsonb_array_elements(r.control_events) WITH ORDINALITY AS events(e,ord)),'[]'::jsonb)))
 FROM mirror.collection_runs r LEFT JOIN LATERAL (
 SELECT count(*) FILTER(WHERE status='pending') pending,count(*) FILTER(WHERE status='collecting') collecting,
 count(*) FILTER(WHERE status='complete') complete,count(*) FILTER(WHERE status='partial') partial,
 count(*) FILTER(WHERE status='inaccessible') inaccessible,count(*) FILTER(WHERE status='failed') failed
 FROM mirror.collection_run_results WHERE run_id=r.run_id) c ON true`

func (s *PostgreSQLReader) ListCollectionRuns(ctx context.Context, f RunFilter) ([]api.CollectionRunSummaryResponse, error) {
	rows, err := s.db.QueryContext(ctx, runSummaryProjection+` WHERE ($1::timestamptz IS NULL OR (r.started_at,r.run_id)<($1,$2::uuid))
 ORDER BY r.started_at DESC,r.run_id DESC LIMIT $3`, f.BeforeAt, nullableUUID(f.BeforeID), f.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []api.CollectionRunSummaryResponse{}
	for rows.Next() {
		var raw []byte
		var item api.CollectionRunSummaryResponse
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}
func nullableUUID(raw string) any {
	if raw == "" {
		return nil
	}
	return raw
}

func (s *PostgreSQLReader) GetCollectionRun(ctx context.Context, id string) (api.CollectionRunSummaryResponse, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, runSummaryProjection+` WHERE r.run_id=$1::uuid`, id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return api.CollectionRunSummaryResponse{}, ErrCollectionRunNotFound
	}
	if err != nil {
		return api.CollectionRunSummaryResponse{}, err
	}
	var result api.CollectionRunSummaryResponse
	err = json.Unmarshal(raw, &result)
	return result, err
}

const runResultsSQL = `SELECT EXISTS(SELECT 1 FROM mirror.collection_runs WHERE run_id=$1::uuid),
 COALESCE((SELECT jsonb_agg(item ORDER BY id) FROM (SELECT rr.project_id id,jsonb_strip_nulls(jsonb_build_object(
 'projectId',rr.project_id,'status',rr.status,'versionId',rr.version_id,'missingAssetCount',rr.missing_asset_count,
 'missingAssets',rr.missing_assets,'attemptCount',rr.attempt_count,'errorCode',rr.error_code,
 'startedAt',rr.started_at,'finishedAt',rr.finished_at)) item FROM mirror.collection_run_results rr
 WHERE rr.run_id=$1::uuid AND rr.project_id>$2 AND ($3='' OR rr.status=$3)
 ORDER BY rr.project_id LIMIT $4) page),'[]'::jsonb)`

func (s *PostgreSQLReader) ListCollectionRunResults(ctx context.Context, id string, f RunResultFilter) ([]api.CollectionRunItemResponse, error) {
	var exists bool
	var raw []byte
	if err := s.db.QueryRowContext(ctx, runResultsSQL, id, f.AfterID, f.Status, f.Limit).Scan(&exists, &raw); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrCollectionRunNotFound
	}
	var result []api.CollectionRunItemResponse
	err := json.Unmarshal(raw, &result)
	return result, err
}

const requestStatsSQL = `SELECT EXISTS(SELECT 1 FROM mirror.collection_runs WHERE run_id=$1::uuid),
 COALESCE((SELECT jsonb_agg(jsonb_build_object('endpointKind',endpoint_kind,'requestCount',requests,
 'status2xxCount',s2xx,'status404Count',s404,'status429Count',s429,'status5xxCount',s5xx,
 'firstByteP50Ms',fb50,'firstByteP95Ms',fb95,'durationP50Ms',d50,'durationP95Ms',d95,
 'responseBytes',bytes,'retryCount',retries) ORDER BY endpoint_kind)
 FROM (SELECT endpoint_kind,count(*) requests,count(*) FILTER(WHERE http_status BETWEEN 200 AND 299) s2xx,
 count(*) FILTER(WHERE http_status=404) s404,count(*) FILTER(WHERE http_status=429) s429,
 count(*) FILTER(WHERE http_status BETWEEN 500 AND 599) s5xx,
 percentile_disc(0.50) WITHIN GROUP(ORDER BY first_byte_ms) FILTER(WHERE first_byte_ms>=0) fb50,
 percentile_disc(0.95) WITHIN GROUP(ORDER BY first_byte_ms) FILTER(WHERE first_byte_ms>=0) fb95,
 percentile_disc(0.50) WITHIN GROUP(ORDER BY duration_ms) FILTER(WHERE duration_ms>=0) d50,
 percentile_disc(0.95) WITHIN GROUP(ORDER BY duration_ms) FILTER(WHERE duration_ms>=0) d95,
 COALESCE(sum(response_bytes),0) bytes,count(*) FILTER(WHERE retry_number>0) retries
 FROM mirror.request_attempts WHERE run_id=$1::uuid GROUP BY endpoint_kind) groups),'[]'::jsonb)`

func (s *PostgreSQLReader) GetRunRequestStats(ctx context.Context, id string) (api.GetRunRequestStatsResponse, error) {
	var exists bool
	var raw []byte
	if err := s.db.QueryRowContext(ctx, requestStatsSQL, id).Scan(&exists, &raw); err != nil {
		return api.GetRunRequestStatsResponse{}, err
	}
	if !exists {
		return api.GetRunRequestStatsResponse{}, ErrCollectionRunNotFound
	}
	result := api.GetRunRequestStatsResponse{RunID: id}
	err := json.Unmarshal(raw, &result.Items)
	return result, err
}

func (s *PostgreSQLReader) CheckAdmin(ctx context.Context) error {
	for _, query := range []string{runSummaryProjection + ` WHERE false`,
		`SELECT project_id,status,version_id,missing_asset_count,missing_assets,attempt_count,error_code,started_at,finished_at FROM mirror.collection_run_results WHERE false`,
		`SELECT run_id,endpoint_kind,http_status,first_byte_ms,duration_ms,response_bytes,retry_number FROM mirror.request_attempts WHERE false`} {
		rows, err := s.db.QueryContext(ctx, query)
		if err != nil {
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
	}
	return nil
}
