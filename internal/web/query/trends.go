package query

import (
	"context"
	"time"

	api "github.com/goplus/rescratch/api/web"
)

func (s *Reader) GetTrends(ctx context.Context, id int64, days int) (api.TrendsResponse, error) {
	result := api.TrendsResponse{ProjectID: id, Days: days, TimeZone: "Asia/Shanghai"}
	// 观察记录决定当天是否实际采样；指标区间只提供数值，不向缺测日填充。
	rows, err := s.db.QueryContext(ctx, `WITH dates AS (
 SELECT (statement_timestamp() AT TIME ZONE 'Asia/Shanghai')::date - n AS day
 FROM generate_series(0,$2::int-1) n
 WHERE EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1 AND status='active')
 ) SELECT to_char(d.day,'YYYY-MM-DD'),o.observed_at,m.loves,m.favorites,m.views
 FROM dates d LEFT JOIN LATERAL (
 SELECT observed_at FROM mirror.observations WHERE project_id=$1 AND metrics IS NOT NULL
 AND COALESCE(metrics->>'loves',metrics->>'favorites',metrics->>'views') IS NOT NULL
 AND observed_at >= (d.day::timestamp AT TIME ZONE 'Asia/Shanghai')
 AND observed_at < ((d.day+1)::timestamp AT TIME ZONE 'Asia/Shanghai') AND observed_at <= statement_timestamp()
 ORDER BY observed_at DESC,observation_id DESC LIMIT 1
 ) o ON true LEFT JOIN LATERAL (
 SELECT loves,favorites,views FROM mirror.project_metric_history WHERE project_id=$1
 AND valid_from<=o.observed_at AND (valid_to IS NULL OR valid_to>o.observed_at)
 ORDER BY valid_from DESC LIMIT 1
 ) m ON true ORDER BY d.day`, id, days)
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
