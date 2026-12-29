package postgres

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

// ReportBatchSize 限制单个事务持锁期间处理的终态数量。
const ReportBatchSize = 8

// AcceptFinalBatch 只接受同一节点的终态。失败时整批回滚，调用方可拆分后重试。
func (c *Core) AcceptFinalBatch(ctx context.Context, id, endpoint string, reports []api.ExecutionReport) error {
	if id == "" || endpoint == "" || len(reports) == 0 || len(reports) > ReportBatchSize {
		return ErrInvalidReport
	}
	for _, r := range reports {
		if !terminal(r.State) {
			return ErrInvalidReport
		}
	}
	return c.commitReports(ctx, reports, true, &api.Target{ExecutorID: id, Endpoint: endpoint})
}

type amounts struct{ release, charge int64 }
type deltas map[string]amounts

// 单个余额最多为 int64。扣减不能超出预留，累计消费与原单条 SQL 一样饱和。
func (m deltas) add(id string, release, charge int64) {
	v := m[id]
	if v.release < 0 || release > math.MaxInt64-v.release {
		v.release = -1
	} else {
		v.release += release
	}
	v.charge += min(charge, math.MaxInt64-v.charge)
	m[id] = v
}

func (m deltas) flush(ctx context.Context, tx *sql.Tx, query string) error {
	if len(m) == 0 {
		return nil
	}
	var ids []string
	var release, charge []int64
	for id, v := range m {
		if v.release < 0 {
			return errors.New("scheduler reservation overflow")
		}
		ids = append(ids, id)
		release = append(release, v.release)
		charge = append(charge, v.charge)
	}
	res, err := tx.ExecContext(ctx, query, pq.Array(ids), pq.Array(release), pq.Array(charge))
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != int64(len(ids)) {
		return errors.New("scheduler reservation mismatch")
	}
	return nil
}

type settlement struct {
	state           scheduler.SchedulerState
	pools           map[string]scheduler.ResourcePool
	groups, charges deltas
	events          []event
	samples         map[sampleKey]correction
}

func (c *Core) commitReports(ctx context.Context, reports []api.ExecutionReport, reconciled bool, source *api.Target) error {
	ids := make([]string, len(reports))
	for i, r := range reports {
		if err := validateReport(r); err != nil {
			return err
		}
		ids[i] = strings.ToLower(r.DispatchID)
		for _, prior := range ids[:i] {
			if prior == ids[i] {
				return ErrInvalidReport
			}
		}
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	state, err := c.guardEpoch(ctx, tx)
	if err != nil {
		return err
	}
	due, err := windowsDue(ctx, tx)
	if err != nil {
		return err
	}
	if due {
		// 放弃共享锁后再独占换窗，避免多个回执同时升级锁。重新核验主权。
		if err = tx.Rollback(); err != nil {
			return err
		}
		tx, err = c.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err = rollWindows(ctx, tx); err != nil {
			return err
		}
		if state, err = c.guardEpoch(ctx, tx); err != nil {
			return err
		}
	}
	b := settlement{state: state, pools: map[string]scheduler.ResourcePool{}, groups: deltas{}, charges: deltas{}, samples: map[sampleKey]correction{}}
	records := map[string]dispatchRecord{}
	// 只有终态会变更组公平计费。进度报告只需保护会话和资源池。
	terminalIDs := make(map[string]bool, len(reports))
	for i, r := range reports {
		terminalIDs[ids[i]] = terminal(r.State)
	}
	var groups, nodes, scopes []string
	pools := []string{}
	err = each(ctx, tx, dispatchRows+`a.dispatch_id=ANY($1::uuid[]) ORDER BY t.id,a.id FOR NO KEY UPDATE OF t,a`, func(row scanner) error {
		v, err := readDispatch(row)
		if err != nil {
			return err
		}
		records[v.Dispatch.DispatchID] = v
		if !v.settled {
			if terminalIDs[v.Dispatch.DispatchID] {
				groups = append(groups, v.group)
			}
			if !reconciled {
				nodes = append(nodes, v.Target.ExecutorID)
			}
			pools = append(pools, v.Dispatch.ResourcePoolIDs...)
		}
		return nil
	}, pq.Array(ids))
	if err != nil {
		return err
	}
	for _, r := range reports {
		if r.ErrorCode == "RATE_LIMITED" {
			scopes = append(scopes, r.ScopeID)
		}
	}
	if len(groups)+len(nodes)+len(pools) > 0 {
		if err = b.lock(ctx, tx, groups, nodes, pools, scopes); err != nil {
			return err
		}
	}
	for i, id := range ids {
		v, ok := records[id]
		if !ok {
			return sql.ErrNoRows
		}

		if err = c.writeReport(ctx, tx, &b, v, reports[i], reconciled, source); err != nil {
			return err
		}
	}
	if err = b.flush(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// 固定顺序锁定本批涉及的组、节点及池。可信终态按派发身份验证，不阻塞当前节点心跳。
// 限速可能影响同作用域的其他池，也要预先排序加锁。
func (b *settlement) lock(ctx context.Context, tx *sql.Tx, groups, nodes, pools, scopes []string) error {
	if len(groups) > 0 {
		if _, err := tx.ExecContext(ctx, `SELECT id FROM scheduler.scheduling_groups WHERE id=ANY($1) ORDER BY id FOR NO KEY UPDATE`, pq.Array(groups)); err != nil {
			return err
		}
	}
	if len(nodes) > 0 {
		if _, err := tx.ExecContext(ctx, `SELECT id FROM scheduler.executors WHERE id=ANY($1) ORDER BY id FOR SHARE`, pq.Array(nodes)); err != nil {
			return err
		}
	}
	// 锁定并读取同一批资源行，避免持锁后再次往返。冷却可能涉及同作用域的额外资源。
	return each(ctx, tx, selectPool+` WHERE id=ANY($1) OR scope_id=ANY($2) ORDER BY id FOR NO KEY UPDATE`, func(row scanner) error {
		p, err := scanPool(row)
		if err == nil {
			b.pools[p.ID] = p
		}
		return err
	}, pq.Array(pools), pq.Array(scopes))
}

func (b *settlement) flush(ctx context.Context, tx *sql.Tx) error {
	if err := b.charges.flush(ctx, tx, `UPDATE scheduler.resource_pools p SET reserved=p.reserved-d.released,
 consumed=LEAST(p.consumed::numeric+d.charged,9223372036854775807)::bigint,updated_at=clock_timestamp()
 FROM unnest($1::text[],$2::bigint[],$3::bigint[]) d(id,released,charged)
 WHERE p.id=d.id AND p.reserved>=d.released`); err != nil {
		return err
	}
	if err := b.groups.flush(ctx, tx, `UPDATE scheduler.scheduling_groups g SET fairness_reserved_usage=g.fairness_reserved_usage-d.released,
 fairness_settled_usage=LEAST(g.fairness_settled_usage::numeric+d.charged,9223372036854775807)::bigint,updated_at=clock_timestamp()
 FROM unnest($1::text[],$2::bigint[],$3::bigint[]) d(id,released,charged)
 WHERE g.id=d.id AND g.fairness_reserved_usage>=d.released`); err != nil {
		return err
	}
	if err := b.flushSamples(ctx, tx); err != nil {
		return err
	}
	return b.appendEvents(ctx, tx)
}

func (b *settlement) appendEvents(ctx context.Context, tx *sql.Tx) error {
	if len(b.events) == 0 {
		return nil
	}
	var tasks, attempts []string
	for _, e := range b.events {
		tasks = append(tasks, e.task)
		attempts = append(attempts, e.attempt)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE scheduler.events SET published_at=clock_timestamp()
 WHERE task_id=ANY($1::uuid[]) AND attempt_id=ANY($2::uuid[]) AND event_type='attempt_dispatched' AND published_at IS NULL`, pq.Array(tasks), pq.Array(attempts)); err != nil {
		return err
	}
	return writeEvents(ctx, tx, b.events, nil)
}

// 事务末尾才取事件锁，保证分页游标不会越过迟提交的低序号事件。
func writeEvents(ctx context.Context, tx *sql.Tx, events []event, o observer) error {
	if len(events) == 0 {
		return nil
	}
	var tasks, attempts, executors, kinds, payloads []string
	for _, e := range events {
		raw, err := e.payload()
		if err != nil {
			return err
		}
		tasks = append(tasks, e.task)
		attempts = append(attempts, e.attempt)
		executors = append(executors, e.executor)
		kinds = append(kinds, e.kind)
		payloads = append(payloads, string(raw))
	}
	// 输入先解析并补齐提交方。写入必须依赖锁行，保证 identity 取号发生在取锁之后。
	// 同一语句内完成，避免拿着事件锁等待客户端发下一条 SQL。
	start := time.Now()
	defer o.mark("write_events", start)
	_, err := tx.ExecContext(ctx, `WITH input AS MATERIALIZED (
 SELECT NULLIF(e.task,'')::uuid AS task,NULLIF(e.attempt,'')::uuid AS attempt,NULLIF(e.node,'') AS node,
 e.kind,e.body::jsonb AS body,t.submitter,e.ord
 FROM unnest($1::text[],$2::text[],$3::text[],$4::text[],$5::text[]) WITH ORDINALITY AS e(task,attempt,node,kind,body,ord)
 LEFT JOIN scheduler.tasks t ON t.id=NULLIF(e.task,'')::uuid
 ), gate AS MATERIALIZED (
 SELECT pg_advisory_xact_lock('scheduler.events'::regclass::bigint) FROM (SELECT count(*) FROM input) prepared
 )
 INSERT INTO scheduler.events(task_id,attempt_id,executor_id,event_type,payload,created_at,submitter)
 SELECT task,attempt,node,kind,body,clock_timestamp(),submitter FROM input CROSS JOIN gate ORDER BY ord`,
		pq.Array(tasks), pq.Array(attempts), pq.Array(executors), pq.Array(kinds), pq.Array(payloads))
	return err
}
