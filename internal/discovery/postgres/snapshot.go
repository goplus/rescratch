package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// 一个会话持有消费权。连接丢失时停止使用该索引，重启后从一致快照重建。
type Estimates struct {
	// 实时模式在获得锁后取估算时点，六组并发时不会用候选查询前的旧时刻。
	Clock   func() time.Time
	mu      sync.Mutex
	conn    *sql.Conn
	changes *sql.Stmt
	busy    bool // 上次有变更时直接取下一批，省去探测往返
	x       *index
}

const estimateLockID = 139002

func (s *Store) StartEstimates(ctx context.Context, now time.Time) error {
	if s.DB.Stats().MaxOpenConnections == 1 {
		return errors.New("incremental estimates require a second database connection")
	}
	conn, err := s.DB.Conn(ctx)
	if err != nil {
		return err
	}
	var owned bool
	if err = conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", estimateLockID).Scan(&owned); err != nil || !owned {
		conn.Close()
		if err != nil {
			return err
		}
		return errors.New("another discovery process owns the estimate index")
	}
	cache := &Estimates{conn: conn, x: newIndex()}
	cache.x.advance(now)
	if err = cache.load(ctx); err != nil {
		cache.Close()
		return err
	}
	cache.changes, err = conn.PrepareContext(ctx, changeQuery)
	if err != nil {
		cache.Close()
		return err
	}
	if err = cache.consume(ctx); err != nil && !errors.Is(err, errBehind) {
		cache.Close()
		return err
	}
	s.Estimates = cache
	return nil
}

func (c *Estimates) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		return
	}
	c.x = nil
	if c.changes != nil {
		c.changes.Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := c.conn.ExecContext(ctx, "SELECT pg_advisory_unlock($1)", estimateLockID); err != nil {
		_ = c.conn.Raw(func(any) error { return driver.ErrBadConn })
	}
	c.conn.Close()
	c.conn = nil
}

// 运行中的变更与冷启动复用同一投影。仅元数据需要排除同任务尚未核验的重复终态。
const factsQuery = `
SELECT s.task_id,s.spec->>'group',coalesce(f.save_only,u.execution_mode='save',false),
 coalesce(f.occurred_at,u.occurred_at,i.result_at),coalesce(f.applied_at,u.applied_at,i.processed_at),
 coalesce(u.objects,0),coalesce(u.concurrency,0),coalesce(u.download_bytes,-1),coalesce(u.upload_bytes,-1),
 coalesce(u.worker_ms,-1),coalesce(u.duration_ms,-1),CASE WHEN f.task_id IS NULL THEN coalesce(u.succeeded,false) ELSE coalesce(f.succeeded,false) END,
 coalesce(u.band,(s.estimate#>>'{inputs,Follow,Band}')::int,-1),
 coalesce(f.project_id,(s.spec#>>'{payload,project_ids,0}')::bigint,0),
 coalesce(f.incremental,false),coalesce(f.reason,''),coalesce(f.round,0),coalesce(f.extension,''),
 coalesce(f.page,0),coalesce(f.page_added,0),coalesce(f.added,0),f.from_at,f.to_at,f.succeeded,
 coalesce(i.follow_positive,0),coalesce(i.follow_total,0)
FROM discovery.submissions s
LEFT JOIN discovery.usage_samples u USING(task_id)
LEFT JOIN discovery.collection_facts f USING(task_id)
LEFT JOIN discovery.inbox i ON i.task_id=s.task_id AND i.result_at IS NOT NULL AND i.follow_total>0
WHERE s.outcome IS DISTINCT FROM 'superseded'
AND (f.task_id IS NOT NULL OR (s.spec->>'task_type'='scratch.project.metadata.v1' AND (u.task_id IS NOT NULL OR i.task_id IS NOT NULL)))
AND NOT coalesce(u.conflicted,false) AND NOT coalesce(f.conflicted,false)
AND NOT EXISTS (SELECT 1 FROM discovery.inbox z WHERE z.task_id=s.task_id AND z.conflicting)
AND (f.task_id IS NOT NULL OR NOT EXISTS (SELECT 1 FROM discovery.inbox z WHERE z.task_id=s.task_id AND z.processed_at IS NULL))
`

func (o *observation) destinations() []any {
	return []any{&o.id, &o.group, &o.save, &o.at, &o.applied, &o.objects, &o.workers, &o.download, &o.upload, &o.worker, &o.duration, &o.success, &o.band, &o.project, &o.incremental, &o.reason, &o.round, &o.extension, &o.page, &o.pageAdded, &o.added, &o.from, &o.to, &o.confirmed, &o.positive, &o.total}
}

func (x *index) readFacts(rows *sql.Rows) error {
	defer rows.Close()
	for rows.Next() {
		var o observation
		if err := rows.Scan(o.destinations()...); err != nil {
			return err
		}
		x.replace(o)
	}
	return rows.Err()
}

func (c *Estimates) load(ctx context.Context) error {
	// 只清空失效队列，随后的一致快照覆盖清空前的提交。重建期间的新变更保留并幂等重放。
	if _, err := c.conn.ExecContext(ctx, "TRUNCATE discovery.estimate_changes"); err != nil {
		return err
	}
	tx, err := c.conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, factsQuery+" AND coalesce(f.occurred_at,u.occurred_at,i.result_at)>=$1", c.x.asOf.Add(-90*day))
	if err != nil {
		return err
	}
	if err = c.x.readFacts(rows); err != nil {
		return err
	}
	if err = c.x.readBatches(ctx, tx, nil); err != nil {
		return err
	}
	return tx.Commit()
}

// 通过一条语句获取同一 MVCC 快照内的变更和事实。并发更新使 revision 不匹配时保留该行。
// OFFSET 0 保证每个变更按 task_id 查找，避免数据库把增量查询改写成全历史连接。
const changeQuery = `WITH pending AS MATERIALIZED (
 SELECT task_id,revision FROM discovery.estimate_changes LIMIT 256
), changes AS (
 DELETE FROM discovery.estimate_changes c USING pending p WHERE c.task_id=p.task_id AND c.revision=p.revision RETURNING c.task_id
)
SELECT p.task_id,coalesce(data.group_name,''),coalesce(data.save,false),
 coalesce(data.occurred_at,now()),coalesce(data.applied_at,now()),
 coalesce(data.objects,0),coalesce(data.workers,0),coalesce(data.download,0),coalesce(data.upload,0),coalesce(data.worker,0),
 coalesce(data.duration,0),coalesce(data.success,false),coalesce(data.band,0),coalesce(data.project,0),
 coalesce(data.incremental,false),coalesce(data.reason,''),coalesce(data.round,0),coalesce(data.extension,''),
 coalesce(data.page,0),coalesce(data.page_added,0),coalesce(data.added,0),data.from_at,data.to_at,data.confirmed,
 coalesce(data.positive,0),coalesce(data.total,0),coalesce(root.key,'')
FROM pending p
LEFT JOIN LATERAL (
 SELECT coalesce(nullif(estimate#>>'{inputs,OriginKey}',''),work_key) AS key
 FROM discovery.submissions WHERE task_id=p.task_id AND spec->>'group'='scratch-discovery'
 AND (range_id IS NOT NULL OR coalesce(estimate#>>'{inputs,OriginKey}','')<>'') OFFSET 0
 ) root ON true
LEFT JOIN LATERAL (` + factsQuery + ` AND s.task_id=p.task_id OFFSET 0) data(id,group_name,save,occurred_at,applied_at,objects,workers,download,upload,worker,duration,success,band,project,incremental,reason,round,extension,page,page_added,added,from_at,to_at,confirmed,positive,total) ON true`

func (c *Estimates) refresh(ctx context.Context, now time.Time) error {
	// 无回执时避免初始化多表连接计划，仍按同一时点推进到期队列。
	if !c.busy {
		var pending bool
		if err := c.conn.QueryRowContext(ctx, "SELECT EXISTS(SELECT FROM discovery.estimate_changes)").Scan(&pending); err != nil {
			return err
		}
		if !pending {
			c.x.advance(now)
			return nil
		}
	}
	for range 16 {
		err := c.consume(ctx)
		if !errors.Is(err, errBehind) {
			if err == nil {
				c.x.advance(now)
			}
			return err
		}
	}
	return errBehind
}

func (c *Estimates) consume(ctx context.Context) error {
	rows, err := c.changes.QueryContext(ctx)
	if err != nil {
		return err
	}
	defer rows.Close()

	count := 0
	var roots []string
	for rows.Next() {
		var o observation
		var root string
		if err = rows.Scan(append(o.destinations(), &root)...); err != nil {
			return err
		}
		c.x.replace(o)
		if root != "" {
			roots = append(roots, root)
		}
		count++
	}
	if err = rows.Err(); err != nil {
		return err
	}
	c.busy = count > 0
	if len(roots) > 0 {
		if err = c.x.readBatches(ctx, c.conn, roots); err != nil {
			return err
		}
		// 批次另查一次，必须再次确认期间没有新提交，才能发布一致结果。
		return errBehind
	}
	if count == 256 {
		return errBehind
	}
	return nil
}

var errBehind = errors.New("estimate changes pending")

func (c *Estimates) snapshot(ctx context.Context, now time.Time, read func(*index)) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.Clock != nil {
		now = c.Clock().UTC().Truncate(time.Microsecond)
	}
	if c.x == nil || now.Before(c.x.asOf) {
		return false
	}
	if err := c.refresh(ctx, now); err != nil {
		if !errors.Is(err, errBehind) {
			slog.Warn("增量估算不可用，回退历史查询", "error", err)
			c.x = nil
		}
		return false
	}
	read(c.x)
	return true
}
