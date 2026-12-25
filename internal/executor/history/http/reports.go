package historyhttp

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/executor"
)

var errInvalid = errors.New("invalid history query")

const runSummaryProjection = `SELECT jsonb_strip_nulls(jsonb_build_object(
 'runId',r.run_id,'configuredProjectCount',r.configured_project_count,
 'status',r.status,'startedAt',r.started_at,'finishedAt',r.finished_at,'throttleCount',r.throttle_count,'pauseCount',r.pause_count,
 'workerCount',r.worker_count,'workerCountPrevious',r.worker_count_previous,
 'phaseCounts',jsonb_build_object('checking',c.checking,'downloading',c.downloading,'uploading',c.uploading,'publishing',c.publishing),
 'pendingCount',c.pending,'collectingCount',c.collecting,'completeCount',c.complete,'partialCount',c.partial,
 'inaccessibleCount',c.inaccessible,'failedCount',c.failed,
 'controlEvents',COALESCE((SELECT jsonb_agg(jsonb_build_object('at',e->'at','action',e->'action','reason',e->'reason',
 'previousRps',e->'previous_rps','newRps',e->'new_rps') ORDER BY ord)
 FROM jsonb_array_elements(r.control_events) WITH ORDINALITY AS events(e,ord)),'[]'::jsonb))) || jsonb_build_object('configSha256',r.config_sha256)
 FROM sync.collection_runs r LEFT JOIN LATERAL (
 SELECT count(*) FILTER(WHERE phase='checking') checking,count(*) FILTER(WHERE phase='downloading') downloading,
 count(*) FILTER(WHERE phase='uploading') uploading,count(*) FILTER(WHERE phase='publishing') publishing,
 count(*) FILTER(WHERE status='pending') pending,count(*) FILTER(WHERE status='collecting') collecting,
 count(*) FILTER(WHERE status='complete') complete,count(*) FILTER(WHERE status='partial') partial,
 count(*) FILTER(WHERE status='inaccessible') inaccessible,count(*) FILTER(WHERE status='failed') failed
 FROM sync.collection_run_results WHERE run_id=r.run_id) c ON true`
const runResultsSQL = `SELECT EXISTS(SELECT 1 FROM sync.collection_runs WHERE run_id=$1::uuid),
 COALESCE((SELECT jsonb_agg(item ORDER BY id) FROM (SELECT rr.project_id id,jsonb_strip_nulls(jsonb_build_object(
 'projectId',rr.project_id,'status',rr.status,'versionId',rr.version_id,'missingAssetCount',rr.missing_asset_count,
 'missingAssets',rr.missing_assets,'attemptCount',rr.attempt_count,'errorCode',rr.error_code,
 'startedAt',rr.started_at,'finishedAt',rr.finished_at,'relatedCollection',rr.related_collection)) || jsonb_build_object('phase',rr.phase) || CASE WHEN rr.receipt_json IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('receipt',rr.receipt_json) END item FROM sync.collection_run_results rr
 WHERE rr.run_id=$1::uuid AND rr.project_id>$2 AND ($3='' OR rr.status=$3)
 ORDER BY rr.project_id LIMIT $4) page),'[]'::jsonb)`
const requestStatsSQL = `SELECT EXISTS(SELECT 1 FROM sync.collection_runs WHERE run_id=$1::uuid),
 COALESCE((SELECT jsonb_agg(jsonb_build_object('endpointKind',endpoint_kind,'requestCount',requests,
 'status2xxCount',s2xx,'status404Count',s404,'status429Count',s429,'status5xxCount',s5xx,
 'firstByteP50Ms',fb[1],'firstByteP95Ms',fb[2],'durationP50Ms',duration[1],'durationP95Ms',duration[2],
 'responseBytes',bytes,'retryCount',retries) ORDER BY endpoint_kind)
 FROM (SELECT endpoint_kind,count(*) requests,count(*) FILTER(WHERE http_status BETWEEN 200 AND 299) s2xx,
 count(*) FILTER(WHERE http_status=404) s404,count(*) FILTER(WHERE http_status=429) s429,
 count(*) FILTER(WHERE http_status BETWEEN 500 AND 599) s5xx,
 percentile_disc(ARRAY[0.50,0.95]) WITHIN GROUP(ORDER BY first_byte_ms) FILTER(WHERE first_byte_ms>=0) fb,
 percentile_disc(ARRAY[0.50,0.95]) WITHIN GROUP(ORDER BY duration_ms) FILTER(WHERE duration_ms>=0) duration,
 COALESCE(sum(response_bytes),0) bytes,count(*) FILTER(WHERE retry_number>0) retries
 FROM sync.request_attempts WHERE run_id=$1::uuid GROUP BY endpoint_kind) groups),'[]'::jsonb)`

type cursor = api.ReportCursor

// Keep the stored receipt and PostgreSQL timestamps in their original wire format.
type page = api.ReportPage[json.RawMessage]

func (s Service) ListRuns(ctx context.Context, q url.Values) (page, error) { return s.list(ctx, q) }
func (s Service) GetRun(ctx context.Context, id string) (json.RawMessage, error) {
	return s.detail(ctx, id)
}
func (s Service) ListRunResults(ctx context.Context, id string, q url.Values) (page, error) {
	return s.results(ctx, q, id)
}
func (s Service) GetRequestStats(ctx context.Context, id string) (api.RequestStatsReport[json.RawMessage], error) {
	return s.stats(ctx, id)
}
func (s Service) GetStageStats(ctx context.Context, id string) (json.RawMessage, error) {
	return s.stageStats(ctx, id)
}

var errMarker = errors.New("invalid marker")

func canonicalID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil && id.String() == s
}

func reportLimit(q url.Values) (int, error) {
	if !q.Has("limit") {
		return 50, nil
	}
	raw := q.Get("limit")
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 1 || limit > 200 || strconv.Itoa(limit) != raw {
		return 0, errInvalid
	}
	return limit, nil
}

func pagination(q url.Values, resource, id, status string) (int, cursor, error) {
	c := cursor{Version: 1, Resource: resource, RunID: id, Status: status}
	limit, err := reportLimit(q)
	if err != nil {
		return 0, c, err
	}
	if raw := q.Get("marker"); raw != "" {
		if len(raw) > 4096 {
			return 0, c, errMarker
		}
		data, err := base64.RawURLEncoding.DecodeString(raw)
		var m cursor
		if err != nil || json.Unmarshal(data, &m) != nil || m.Version != 1 || m.Resource != resource || m.RunID != id || m.Status != status {
			return 0, c, errMarker
		}
		switch resource {
		case "runs":
			if m.At == nil || m.At.IsZero() || m.At.Year() < 1 || !canonicalID(m.BeforeID) || m.AfterID != 0 {
				return 0, c, errMarker
			}
		case "results":
			if m.AfterID <= 0 || m.At != nil || m.BeforeID != "" {
				return 0, c, errMarker
			}
		}
		c = m
	}
	return limit, c, nil
}
func encodeCursor(c cursor) string {
	data, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(data)
}
func (s Service) list(ctx context.Context, q url.Values) (page, error) {
	limit, c, err := pagination(q, "runs", "", "")
	if err != nil {
		return page{}, err
	}
	where := ""
	args := []any{limit + 1}
	if c.At != nil {
		where = " WHERE (r.started_at,r.run_id)<($2,$3::uuid)"
		args = append(args, c.At, c.BeforeID)
	}
	rows, err := s.DB.QueryContext(ctx, runSummaryProjection+where+" ORDER BY r.started_at DESC,r.run_id DESC LIMIT $1", args...)
	if err != nil {
		return page{}, err
	}
	defer rows.Close()
	out := page{Items: []json.RawMessage{}, Limit: limit}
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return page{}, err
		}
		out.Items = append(out.Items, raw)
	}
	if err = rows.Err(); err != nil {
		return page{}, err
	}
	if len(out.Items) > limit {
		var last struct {
			RunID     string    `json:"runId"`
			StartedAt time.Time `json:"startedAt"`
		}
		if err = json.Unmarshal(out.Items[limit-1], &last); err != nil {
			return page{}, err
		}
		c.At = &last.StartedAt
		c.BeforeID = last.RunID
		out.NextMarker = encodeCursor(c)
		out.Items = out.Items[:limit]
	}
	return out, nil
}
func (s Service) detail(ctx context.Context, id string) (json.RawMessage, error) {
	if !canonicalID(id) {
		return nil, errInvalid
	}
	var raw []byte
	err := s.DB.QueryRowContext(ctx, runSummaryProjection+" WHERE r.run_id=$1", id).Scan(&raw)
	return raw, err
}
func (s Service) results(ctx context.Context, q url.Values, id string) (page, error) {
	if !canonicalID(id) {
		return page{}, errInvalid
	}
	status := q.Get("status")
	switch status {
	case "", "pending", "collecting", "complete", "partial", "inaccessible", "failed":
	default:
		return page{}, errInvalid
	}
	limit, c, err := pagination(q, "results", id, status)
	if err != nil {
		return page{}, err
	}
	var exists bool
	var raw []byte
	if err = s.DB.QueryRowContext(ctx, runResultsSQL, id, c.AfterID, status, limit+1).Scan(&exists, &raw); err != nil {
		return page{}, err
	}
	if !exists {
		return page{}, sql.ErrNoRows
	}
	out := page{Limit: limit}
	if err = json.Unmarshal(raw, &out.Items); err != nil {
		return page{}, err
	}
	if len(out.Items) > limit {
		var last struct {
			ID int64 `json:"projectId"`
		}
		if err = json.Unmarshal(out.Items[limit-1], &last); err != nil {
			return page{}, err
		}
		c.AfterID = last.ID
		out.NextMarker = encodeCursor(c)
		out.Items = out.Items[:limit]
	}
	return out, nil
}
func (s Service) stats(ctx context.Context, id string) (api.RequestStatsReport[json.RawMessage], error) {
	out := api.RequestStatsReport[json.RawMessage]{RunID: id}
	if !canonicalID(id) {
		return out, errInvalid
	}
	var exists bool
	if err := s.DB.QueryRowContext(ctx, requestStatsSQL, id).Scan(&exists, &out.Items); err != nil {
		return out, err
	}
	if !exists {
		return out, sql.ErrNoRows
	}
	return out, nil
}

func (s Service) stageStats(ctx context.Context, id string) (json.RawMessage, error) {
	if !canonicalID(id) {
		return nil, errInvalid
	}
	var report json.RawMessage
	err := s.DB.QueryRowContext(ctx, `SELECT coalesce((
 SELECT jsonb_object_agg(key,jsonb_build_object('samples',samples,'totalMs',total_ms,'maxMs',max_ms))
 FROM (
  SELECT key,sum((value->>'samples')::bigint) samples,sum((value->>'totalMs')::bigint) total_ms,
         max((value->>'maxMs')::bigint) max_ms
  FROM sync.collection_run_results r CROSS JOIN LATERAL jsonb_each(r.stage_stats)
  WHERE r.run_id=run.run_id GROUP BY key
 ) stages
 ),'{}'::jsonb) FROM sync.collection_runs run WHERE run_id=$1`, id).Scan(&report)
	return report, err
}
