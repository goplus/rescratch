package postgres

import (
	"context"
	"database/sql"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/lib/pq"
)

type batch struct {
	key                      d.WorkKey
	start                    int64
	accessible, inaccessible int64
}
type scanRange struct {
	starts  *rankNode
	batches map[int64]batch
}

// 补查和冲突只重新汇总对应的原始批次。冷启动和增量使用相同的首次确认规则。
const batchSQL = ` children AS (
 SELECT r.key,s.task_id FROM roots r JOIN discovery.submissions s ON s.work_key=r.key
 UNION ALL SELECT r.key,s.task_id FROM roots r JOIN discovery.submissions s ON s.estimate->'inputs'->>'OriginKey'=r.key
 ), confirmed AS (
 SELECT DISTINCT ON (c.key,v."ProjectID") c.key,v."Outcome" AS outcome,i.processed_at
 FROM children c JOIN discovery.inbox i USING(task_id)
 CROSS JOIN LATERAL jsonb_to_recordset(i.facts->'items') AS v("ProjectID" bigint,"Outcome" text)
 WHERE i.processed_at IS NOT NULL AND i.has_confirmed
 AND NOT EXISTS(SELECT 1 FROM discovery.inbox z WHERE z.task_id=c.task_id AND (z.processed_at IS NULL OR z.conflicting))
 AND v."Outcome" IN ('saved','unchanged','save_failed','inaccessible')
 ORDER BY c.key,v."ProjectID",i.processed_at,i.event_id)
 SELECT s.range_id,s.work_key,(s.spec#>>'{payload,start_id}')::bigint,
 count(*) FILTER(WHERE c.outcome<>'inaccessible'),count(*) FILTER(WHERE c.outcome='inaccessible'),max(c.processed_at)
 FROM roots r JOIN discovery.submissions s ON s.work_key=r.key LEFT JOIN confirmed c ON c.key=r.key
 WHERE s.range_id IS NOT NULL AND s.spec#>>'{payload,start_id}' IS NOT NULL
 GROUP BY s.work_key`

func (x *index) readBatches(ctx context.Context, db interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, keys []string) error {
	roots := "SELECT work_key FROM discovery.submissions WHERE range_id IS NOT NULL"
	var args []any
	if len(keys) > 0 {
		roots = "SELECT DISTINCT unnest($1::text[])"
		args = append(args, pq.Array(keys))
	}
	rows, err := db.QueryContext(ctx, "WITH roots(key) AS MATERIALIZED ("+roots+"),"+batchSQL, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id d.RangeID
		var b batch
		var latest *time.Time
		if err = rows.Scan(&id, &b.key, &b.start, &b.accessible, &b.inaccessible, &latest); err != nil {
			return err
		}
		x.setBatch(id, b, latest)
	}
	return rows.Err()
}

func (x *index) setBatch(id d.RangeID, b batch, latest *time.Time) {
	if latest != nil && latest.After(x.batchTime) {
		x.batchTime = *latest
	}
	r := x.ranges[id]
	if r == nil {
		r = &scanRange{batches: make(map[int64]batch)}
		x.ranges[id] = r
	}
	value := fraction{b.start, 1}
	if _, ok := r.batches[b.start]; ok {
		r.starts = r.starts.change(value, -1)
		delete(r.batches, b.start)
	}
	if latest != nil {
		r.batches[b.start] = b
		r.starts = r.starts.change(value, 1)
	}
}

func (r *scanRange) fill(n *rankNode, high int64, out *d.ScanInput) {
	if n == nil || len(out.BatchKeys) >= 5 {
		return
	}
	if n.value.num > high {
		r.fill(n.left, high, out)
		if len(out.BatchKeys) >= 5 {
			return
		}
		b := r.batches[n.value.num]
		out.BatchKeys = append(out.BatchKeys, b.key)
		out.Accessible += d.Count(b.accessible)
		out.Inaccessible += d.Count(b.inaccessible)
	}
	r.fill(n.right, high, out)
}
