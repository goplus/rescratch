package query

import (
	"context"
	"time"

	api "github.com/goplus/rescratch/api/web"
)

func (s *Reader) GetTrends(ctx context.Context, id int64, days int) (api.TrendsResponse, error) {
	result := api.TrendsResponse{ProjectID: id, Days: days, TimeZone: "Asia/Shanghai"}
	// 迁移 006 前的指标只认历史记录关联的来源观察，不能用有效区间填充缺测日。
	rows, err := s.db.QueryContext(ctx, `WITH dates AS (
 SELECT (statement_timestamp() AT TIME ZONE 'Asia/Shanghai')::date - n AS day
 FROM generate_series(0,$2::int-1) n
 WHERE EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1 AND status='active')
 ) SELECT to_char(d.day,'YYYY-MM-DD'),o.observed_at,o.loves,o.favorites,o.views
 FROM dates d LEFT JOIN LATERAL (
 SELECT observed_at,
 CASE WHEN metrics IS NULL THEN h.loves ELSE (metrics->>'loves')::bigint END AS loves,
 CASE WHEN metrics IS NULL THEN h.favorites ELSE (metrics->>'favorites')::bigint END AS favorites,
 CASE WHEN metrics IS NULL THEN h.views ELSE (metrics->>'views')::bigint END AS views
 FROM mirror.observations obs
 LEFT JOIN mirror.project_metric_history h ON obs.metrics IS NULL
 AND h.project_id=obs.project_id AND h.source_observation_id=obs.observation_id
 WHERE obs.project_id=$1
 AND (COALESCE(metrics->>'loves',metrics->>'favorites',metrics->>'views') IS NOT NULL
 OR COALESCE(h.loves,h.favorites,h.views) IS NOT NULL)
 AND observed_at >= (d.day::timestamp AT TIME ZONE 'Asia/Shanghai')
 AND observed_at < ((d.day+1)::timestamp AT TIME ZONE 'Asia/Shanghai') AND observed_at <= statement_timestamp()
 ORDER BY observed_at DESC,observation_id DESC LIMIT 1
 ) o ON true ORDER BY d.day`, id, days)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	zone := time.FixedZone(result.TimeZone, 8*3600)
	for rows.Next() {
		var point api.TrendPoint
		if err = rows.Scan(&point.Date, &point.SampledAt, &point.Loves, &point.Favorites, &point.Views); err != nil {
			return result, err
		}
		if point.SampledAt != nil {
			local := point.SampledAt.In(zone)
			point.SampledAt = &local
		}
		result.Points = append(result.Points, point)
	}
	if err = rows.Err(); err != nil {
		return result, err
	}
	if len(result.Points) == 0 {
		return result, ErrProjectNotFound
	}
	return result, nil
}
