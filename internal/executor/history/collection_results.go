package history

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/url"
	"time"

	api "github.com/goplus/rescratch/api/executor"
)

const collectionResultsSQL = `
WITH window_results AS NOT MATERIALIZED (
	SELECT run_id, project_id, status, phase, attempt_count, finished_at, error_code
	FROM sync.collection_run_results
	WHERE finished_at >= $1 AND finished_at < $2
	  AND status IN ('complete', 'partial', 'inaccessible', 'failed')
), page AS (
	SELECT *
	FROM window_results
	WHERE ($3 = '' OR status = $3)
	  AND ($5::timestamptz IS NULL OR (finished_at, run_id, project_id) < ($5, $6::uuid, $7::bigint))
	ORDER BY finished_at DESC, run_id DESC, project_id DESC
	LIMIT $4
)
SELECT count(*) FILTER (WHERE status = 'complete'),
       count(*) FILTER (WHERE status = 'partial'),
       count(*) FILTER (WHERE status = 'inaccessible'),
       count(*) FILTER (WHERE status = 'failed'),
       coalesce((
	       SELECT jsonb_agg(jsonb_build_object(
		       'runId', run_id, 'projectId', project_id, 'status', status,
		       'phase', phase, 'attemptCount', attempt_count, 'finishedAt', finished_at, 'errorCode', error_code
	       ) ORDER BY finished_at DESC, run_id DESC, project_id DESC)
	       FROM page
       ), '[]'::jsonb)
FROM window_results`

type collectionResultsCursor struct {
	Version    int       `json:"v"`
	Resource   string    `json:"resource"`
	From       time.Time `json:"from"`
	To         time.Time `json:"to"`
	Status     string    `json:"status"`
	FinishedAt time.Time `json:"finishedAt"`
	RunID      string    `json:"runId"`
	ProjectID  int64     `json:"projectId"`
}

func collectionResultsQuery(q url.Values, now time.Time) (int, collectionResultsCursor, error) {
	const resource = "collection-results"
	c := collectionResultsCursor{Version: 1, Resource: resource}
	for key, values := range q {
		switch key {
		case "from", "to", "status", "limit", "marker":
			if len(values) == 1 {
				continue
			}
		}
		return 0, c, errInvalid
	}
	limit, err := reportLimit(q)
	if err != nil || !validFinishedStatus(q.Get("status")) {
		return 0, c, errInvalid
	}
	from, err := reportTime(q, "from")
	if err != nil {
		return 0, c, err
	}
	to, err := reportTime(q, "to")
	if err != nil {
		return 0, c, err
	}

	if raw := q.Get("marker"); raw != "" {
		if len(raw) > 4096 {
			return 0, c, errMarker
		}
		data, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || json.Unmarshal(data, &c) != nil || c.Version != 1 || c.Resource != resource ||
			!validWindow(c.From, c.To) || !validFinishedStatus(c.Status) ||
			!canonicalID(c.RunID) || c.ProjectID <= 0 ||
			c.FinishedAt.Before(c.From) || !c.FinishedAt.Before(c.To) ||
			c.FinishedAt.Nanosecond()%1000 != 0 {
			return 0, c, errMarker
		}
		if from != nil && !from.Equal(c.From) || to != nil && !to.Equal(c.To) ||
			q.Has("status") && q.Get("status") != c.Status {
			return 0, c, errMarker
		}
		c.From, c.To, c.FinishedAt = c.From.UTC(), c.To.UTC(), c.FinishedAt.UTC()
		return limit, c, nil
	}

	c.To = now.UTC().Truncate(time.Microsecond)
	if to != nil {
		c.To = *to
	}
	c.From = c.To.Add(-24 * time.Hour)
	if from != nil {
		c.From = *from
	}
	if !validWindow(c.From, c.To) {
		return 0, c, errInvalid
	}
	c.Status = q.Get("status")
	return limit, c, nil
}

func validFinishedStatus(status string) bool {
	switch status {
	case "", "complete", "partial", "inaccessible", "failed":
		return true
	default:
		return false
	}
}

func reportTime(q url.Values, name string) (*time.Time, error) {
	if !q.Has(name) {
		return nil, nil
	}
	at, err := time.Parse(time.RFC3339Nano, q.Get(name))
	at = at.UTC()
	if err != nil || at.Year() < 1 || at.Year() > 9999 {
		return nil, errInvalid
	}
	return &at, nil
}

func validWindow(from, to time.Time) bool {
	return from.UTC().Year() >= 1 && to.UTC().Year() <= 9999 && from.Before(to)
}

func (s Service) collectionResults(ctx context.Context, q url.Values) (api.CollectionResultsResponse, error) {
	limit, c, err := collectionResultsQuery(q, time.Now())
	var out api.CollectionResultsResponse
	if err != nil {
		return out, err
	}
	out.From, out.To, out.Limit = c.From, c.To, limit
	var position *time.Time
	var runID *string
	if c.ProjectID != 0 {
		position, runID = &c.FinishedAt, &c.RunID
	}
	var raw []byte
	err = s.DB.QueryRowContext(ctx, collectionResultsSQL,
		ceilMicrosecond(c.From), ceilMicrosecond(c.To), c.Status, limit+1, position, runID, c.ProjectID,
	).Scan(&out.Counts.Complete, &out.Counts.Partial, &out.Counts.Inaccessible, &out.Counts.Failed, &raw)
	if err != nil {
		return out, err
	}
	if err := json.Unmarshal(raw, &out.Items); err != nil {
		return out, err
	}
	for i := range out.Items {
		out.Items[i].FinishedAt = out.Items[i].FinishedAt.UTC()
	}
	if len(out.Items) > limit {
		last := out.Items[limit-1]
		c.FinishedAt, c.RunID, c.ProjectID = last.FinishedAt, last.RunID, last.ProjectID
		data, err := json.Marshal(c)
		if err != nil {
			return out, err
		}
		out.NextMarker = base64.RawURLEncoding.EncodeToString(data)
		out.Items = out.Items[:limit]
	}
	return out, nil
}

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
func (s Service) ListCollectionResults(ctx context.Context, q url.Values) (api.CollectionResultsResponse, error) {
	return s.collectionResults(ctx, q)
}

// PostgreSQL stores microseconds. Rounding both bounds up preserves [from, to).
func ceilMicrosecond(at time.Time) time.Time {
	return at.Add(time.Microsecond - time.Nanosecond).Truncate(time.Microsecond)
}
