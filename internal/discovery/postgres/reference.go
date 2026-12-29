package postgres

import (
	"context"
	"database/sql"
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

// 同一 UTC 日只由一个事务生成快照。读者等待构建完成后复查，失败回滚可重建。
// 同分合并后取第一条 >= 本次增速的记录。正无穷哨兵覆盖超过最高增速的查询。
func (s *Store) reference(ctx context.Context, day time.Time, needed []threshold) (ranks, error) {
	out := ranks{}
	if len(needed) == 0 {
		return out, nil
	}
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// 允许同日并发读取，只阻止过期清理在检查和查询之间移除排名。
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock_shared(139004,$1::int)`, day.Unix()/86400); err != nil {
		return nil, err
	}
	const exists = `SELECT EXISTS(SELECT FROM discovery.heat_ranks WHERE cutoff=$1 AND metric=0 AND rate='Infinity')`
	var ready bool
	if err = tx.QueryRowContext(ctx, exists, day).Scan(&ready); err != nil {
		return nil, err
	}
	if !ready {
		if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(139003,$1::int)`, day.Unix()/86400); err != nil {
			return nil, err
		}
		if err = tx.QueryRowContext(ctx, exists, day).Scan(&ready); err != nil {
			return nil, err
		}
	}
	if !ready {
		if _, err = tx.ExecContext(ctx, `DELETE FROM discovery.heat_ranks WHERE cutoff=$1`, day); err != nil {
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
 INSERT INTO discovery.heat_ranks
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
 CROSS JOIN LATERAL (SELECT smaller,total FROM discovery.heat_ranks
 WHERE cutoff=$2 AND metric=x."Metric" AND rate>=x."Rate" ORDER BY rate LIMIT 1) r`, string(raw), day)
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
