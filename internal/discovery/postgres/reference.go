package postgres

import (
	"context"
	"encoding/json"
	"time"
)

type threshold struct {
	Metric int
	Rate   float64
}
type rank struct{ lower, total int64 }
type ranks map[threshold]rank

func (r ranks) Rank(metric int, rate float64) (int64, int64) {
	v := r[threshold{metric, rate}]
	return v.lower, v.total
}

// 在连接内复用当天的累计频数。临时表只保留一个 UTC 日，连接关闭即回收。
// 同分合并后取第一条 >= 本次增速的记录。正无穷哨兵覆盖超过最高增速的查询。
func (s *Store) reference(ctx context.Context, day time.Time, needed []threshold) (ranks, error) {
	out := ranks{}
	if len(needed) == 0 {
		return out, nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `CREATE TEMP TABLE IF NOT EXISTS discovery_heat_ranks(
 cutoff timestamptz NOT NULL, metric int NOT NULL, rate float8 NOT NULL,
 smaller bigint NOT NULL,total bigint NOT NULL,PRIMARY KEY(metric,rate))`); err != nil {
		return nil, err
	}
	var ready bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM pg_temp.discovery_heat_ranks WHERE metric=0 AND rate='Infinity' AND cutoff=$1)`, day).Scan(&ready); err != nil {
		return nil, err
	}
	if !ready {
		if _, err = tx.ExecContext(ctx, `TRUNCATE pg_temp.discovery_heat_ranks`); err != nil {
			return nil, err
		}
		_, err = tx.ExecContext(ctx, `WITH latest(metric,rate) AS (
 SELECT DISTINCT ON (entry.key,n) n,(entry.value->'Growth'->>n)::float8
 FROM discovery.inbox i CROSS JOIN LATERAL jsonb_each(i.facts->'heat') entry
 CROSS JOIN generate_series(0,2) n
 WHERE i.facts ? 'heat' AND i.processed_at<$1 AND i.processed_at>=$2 AND NOT i.conflicting
 AND (entry.value->'Samples'->-1->>'observedAt')::timestamptz >= $2
 AND (entry.value->'Samples'->-1->>'observedAt')::timestamptz < $1
 AND entry.value->'Growth'->>n IS NOT NULL
 ORDER BY entry.key,n,(entry.value->'Samples'->-1->>'observedAt')::timestamptz DESC,i.event_id),
 freq AS (
 SELECT metric,rate,count(*) AS n FROM latest GROUP BY metric,rate
 UNION ALL SELECT n,'Infinity'::float8,0 FROM generate_series(0,2) n)
 INSERT INTO pg_temp.discovery_heat_ranks
 SELECT $1,metric,rate,sum(n) OVER (PARTITION BY metric ORDER BY rate)-n,
 sum(n) OVER (PARTITION BY metric) FROM freq`, day, day.AddDate(0, 0, -30))
		if err != nil {
			return nil, err
		}
	}
	raw, err := json.Marshal(needed)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `SELECT x."Metric",x."Rate",r.smaller,r.total
 FROM (SELECT DISTINCT * FROM jsonb_to_recordset($1) q("Metric" int,"Rate" float8)) x
 CROSS JOIN LATERAL (SELECT smaller,total FROM pg_temp.discovery_heat_ranks
 WHERE metric=x."Metric" AND rate>=x."Rate" ORDER BY rate LIMIT 1) r`, string(raw))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var k threshold
		var v rank
		if err = rows.Scan(&k.Metric, &k.Rate, &v.lower, &v.total); err != nil {
			return nil, err
		}
		out[k] = v
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return out, tx.Commit()
}
