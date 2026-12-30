package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"math"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

// 同一调度范围先锁计数行，随后按任务、组、节点、池 ID 顺序复核。
// 此事务不调用 Executor。任何写入失败都丢弃派生索引，由下轮从已提交行重建。
func (c *Core) Reserve(ctx context.Context) (*scheduler.Delivery, error) {
	return c.ReserveOn(ctx, nil)
}

// ReserveOn 在初选和加锁复核时使用同一份可用会话清单。nil 沿用数据库心跳策略。
func (c *Core) ReserveOn(ctx context.Context, sessions map[string]string) (delivery *scheduler.Delivery, err error) {
	return c.ReserveTimed(ctx, sessions, nil)
}

// ReserveReadyBatch 只完成调度、资源预留和租约创建，然后写入内存 Ready Queue。
// 调用方仍可使用 ReserveBatch 保持旧的主动派发模式。
func (c *Core) ReserveReadyBatch(ctx context.Context, opt ReserveOptions) (int, error) {
	opt.Ready = true
	ds, err := c.ReserveBatch(ctx, opt)
	if err != nil {
		return 0, err
	}
	if err := c.enqueueReady(ds); err != nil {
		// 事务已经提交但内存写入失败时，只补齐数据库中的 ready 行，
		// 保留其他正在领取的项目，保证任务不会停留在 ready 状态却永远不可领取。
		if restoreErr := c.enqueuePersistedReady(ctx); restoreErr != nil {
			return 0, errors.Join(err, restoreErr)
		}
		return 0, err
	}
	return len(ds), nil
}

func (c *Core) enqueuePersistedReady(ctx context.Context) error {
	rows, err := c.db.QueryContext(ctx, `SELECT t.id,t.payload,t.task_type,a.lease_id,a.lease_expires_at
 FROM scheduler.tasks t JOIN scheduler.task_attempts a ON a.task_id=t.id AND a.settled_at IS NULL
 WHERE t.status='ready' ORDER BY t.ready_sequence,t.id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var item scheduler.ReadyItem
		if err := rows.Scan(&item.ItemID, &item.Payload, &item.TaskType, &item.LeaseID, &item.LeaseExpiresAt); err != nil {
			return err
		}
		if c.ready.Contains(item.ItemID) {
			continue
		}
		var body struct {
			ProjectID int64 `json:"project_id"`
		}
		if json.Unmarshal(item.Payload, &body) == nil {
			item.ProjectID = body.ProjectID
		}
		if err := c.ready.Push(item); err != nil && !errors.Is(err, scheduler.ErrReadyItemDuplicate) {
			return err
		}
	}
	return rows.Err()
}

func (c *Core) enqueueReady(ds []*scheduler.Delivery) error {
	items := make([]scheduler.ReadyItem, 0, len(ds))
	for _, d := range ds {
		if d == nil || d.Dispatch.LeaseID == "" || d.Dispatch.LeaseExpiresAt == nil {
			return errors.New("ready delivery missing lease")
		}
		var projectID int64
		var body struct {
			ProjectID int64 `json:"project_id"`
		}
		if len(d.Dispatch.Payload) != 0 && json.Unmarshal(d.Dispatch.Payload, &body) == nil {
			projectID = body.ProjectID
		}
		items = append(items, scheduler.ReadyItem{ItemID: d.Dispatch.TaskID, ProjectID: projectID, TaskType: d.Dispatch.TaskType, Payload: d.Dispatch.Payload, LeaseID: d.Dispatch.LeaseID, LeaseExpiresAt: d.Dispatch.LeaseExpiresAt.UTC()})
	}
	return c.ready.Push(items...)
}

// ReserveTimed 单独测量带行锁的 SQL 耗时，包含数据库往返及锁等待。
func (c *Core) ReserveTimed(ctx context.Context, sessions map[string]string, observe func(string, time.Time)) (delivery *scheduler.Delivery, err error) {
	ds, err := c.ReserveBatch(ctx, ReserveOptions{Sessions: sessions, Limit: 1, Observe: observe})
	if len(ds) == 0 {
		return nil, err
	}
	return ds[0], err
}

const ReserveBatchSize = 8

type ReserveOptions struct {
	Sessions  map[string]string // 可派发会话，空映射禁止派发
	Remaining map[string]int    // 节点剩余发送名额，nil 表示不额外限制
	Limit     int               // 本轮全局剩余发送名额
	Observe   func(string, time.Time)
	Ready     bool // 只创建 Ready Queue 项，不调用 Executor
}

type observer func(string, time.Time)

func (o observer) mark(stage string, start time.Time) {
	if o != nil {
		o(stage, start)
	}
}

// ReserveBatch 提交后才能发送。提交结果不明时返回派发身份和错误，仅供对账。
func (c *Core) ReserveBatch(ctx context.Context, opt ReserveOptions) (deliveries []*scheduler.Delivery, err error) {
	if opt.Limit <= 0 {
		return nil, nil
	}
	opt.Limit = min(opt.Limit, ReserveBatchSize)
	observe := observer(opt.Observe)
	c.mu.Lock()
	defer c.mu.Unlock()
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	start := time.Now()
	state, err := c.lockState(ctx, tx)
	observe.mark("lock_state", start)
	if err != nil {
		return nil, err
	}
	due, err := windowsDue(ctx, tx)
	if err != nil {
		return nil, err
	}
	if due {
		if err = rollWindows(ctx, tx); err != nil {
			return nil, err
		}
	}
	// 从更新派生索引起才需要在失败时重建，等待状态锁失败不影响缓存。
	defer func() {
		if err != nil {
			c.queue = nil
		}
	}()
	start = time.Now()
	if err = c.refresh(ctx, tx); err != nil {
		return nil, err
	}
	observe.mark("refresh_queue", start)
	start = time.Now()
	r, err := readRound(ctx, tx, state, opt.Sessions)
	if err != nil {
		return nil, err
	}
	observe.mark("read_round", start)
	start = time.Now()
	picks, ids, err := c.plan(ctx, r, opt, nil)
	if err != nil {
		return nil, err
	}
	observe.mark("select_task", start)
	expired, err := expireTasks(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	var events []event
	if len(picks) > 0 {
		start = time.Now()
		locked, err := c.lockBatch(ctx, tx, picks, observe)
		if err != nil {
			return nil, err
		}
		observe.mark("lock_resources", start)
		start = time.Now()
		r, err = readRound(ctx, tx, state, opt.Sessions)
		if err != nil {
			return nil, err
		}
		picks, ids, err = c.plan(ctx, r, opt, locked)
		if err != nil {
			return nil, err
		}
		more, err := expireTasks(ctx, tx, ids)
		if err != nil {
			return nil, err
		}
		expired = append(expired, more...)
		observe.mark("recheck", start)
		if len(picks) > 0 {
			start = time.Now()
			deliveries, events, err = c.writeReservations(ctx, tx, r, picks, locked.tasks, opt.Ready)
			if err != nil {
				return nil, err
			}
			observe.mark("write_reservation", start)
		}
	}
	var all []event
	for _, id := range expired {
		usage, err := totalUsage(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		all = append(all, event{task: id, kind: "task_expired", status: api.TaskExpired, result: api.TaskResult{ActualUsage: usage}})
	}
	if err = writeEvents(ctx, tx, append(all, events...), observe); err != nil {
		return nil, err
	}
	start = time.Now()
	err = tx.Commit()
	observe.mark("commit", start)
	if err != nil {
		return deliveries, err
	}
	for _, d := range deliveries {
		c.queue.Remove(d.Dispatch.TaskID)
		c.pricing.remove(d.Dispatch.TaskID)
	}
	return deliveries, nil
}

func logMissing(ctx context.Context, s scheduler.Selection) {
	if len(s.Missing) > 0 {
		slog.WarnContext(ctx, "scheduler window usage missing", "tasks", s.Missing, "truncated", s.MissingTruncated)
	}
}

func expireTasks(ctx context.Context, tx *sql.Tx, ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var expired []string
	err := each(ctx, tx, `UPDATE scheduler.tasks t SET status='expired',updated_at=clock_timestamp()
  WHERE id=ANY($1::uuid[]) AND status='queued' AND expires_at<=clock_timestamp()
  AND NOT EXISTS (SELECT 1 FROM scheduler.task_attempts a WHERE a.task_id=t.id AND a.settled_at IS NULL)
  RETURNING id`, func(row scanner) error {
		var id string
		if err := row.Scan(&id); err != nil {
			return err
		}
		expired = append(expired, id)
		return nil
	}, pq.Array(ids))
	return expired, err
}

type poolHold struct {
	ID     string     `json:"id"`               // 锁定的共享池
	Amount int64      `json:"amount"`           // 周期累计量、共享名额或零
	Window *time.Time `json:"window,omitempty"` // 原始预算窗口
}
type reservation struct {
	Target api.Target `json:"target"` // 重启后仍查询派发时的原会话
	Holds  []poolHold `json:"holds"`  // 包括仅用于限速的池
}

func lockResources(ctx context.Context, tx *sql.Tx, group, node string, pools []string) error {
	var id string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM scheduler.scheduling_groups WHERE id=$1 FOR NO KEY UPDATE`, group).Scan(&id); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `SELECT id FROM scheduler.executors WHERE id=$1 FOR NO KEY UPDATE`, node).Scan(&id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `SELECT id FROM scheduler.resource_pools WHERE id=ANY($1) ORDER BY id FOR NO KEY UPDATE`, pq.Array(pools)); err != nil {
		return err
	}
	return nil
}

type lockedBatch struct {
	tasks map[string]scheduler.Task
	nodes map[string]bool
}

// 两轮各自独占 readRound 返回的快照，模拟扣减不污染队列和调用方的发送名额。
// 复核时如首选变成未锁定的任务或节点，保留已通过的前缀，下一轮重新竞争。
func (c *Core) plan(ctx context.Context, r scheduler.Round, opt ReserveOptions, locked *lockedBatch) ([]*scheduler.Choice, []string, error) {
	left := maps.Clone(opt.Remaining)
	for i, e := range r.Executors {
		if left != nil && left[e.ID] <= 0 {
			r.Executors[i].Enabled = false
		}
	}
	var picks []*scheduler.Choice
	var expired []string
	for range opt.Limit {
		s, err := c.queue.Next(r)
		if err != nil {
			return nil, nil, err
		}
		if len(picks) == 0 {
			logMissing(ctx, s)
		}
		for _, id := range s.Expired {
			c.pricing.remove(id)
		}
		expired = append(expired, s.Expired...)
		ch := s.Choice
		if ch == nil {
			break
		}
		if locked != nil {
			t, ok := locked.tasks[ch.TaskID]
			if !ok || !locked.nodes[ch.ExecutorID] || t.Spec.Group != ch.GroupID || t.Spec.TaskType != ch.TaskType {
				break
			}
		}
		g := r.Groups[ch.GroupID]
		if g.FairnessReservedUsage > math.MaxInt64-ch.Effective.DurationMS {
			return nil, nil, errors.New("scheduler fairness reservation overflow")
		}
		g.Occupied++
		g.FairnessReservedUsage += ch.Effective.DurationMS
		r.Groups[ch.GroupID] = g
		r.State = ch.NextState
		r.Unsettled[ch.TaskID] = true
		for i := range r.Executors {
			e := &r.Executors[i]
			if e.ID == ch.ExecutorID {
				e.Occupied++
				if left != nil {
					left[e.ID]--
					if left[e.ID] == 0 {
						e.Enabled = false
					}
				}
				break
			}
		}
		for _, h := range c.holds(r, ch) {
			pool := r.Pools[h.ID]
			pool.Reserved += h.Amount
			r.Pools[h.ID] = pool
		}
		picks = append(picks, ch)
	}
	return picks, expired, nil
}

func (c *Core) holds(r scheduler.Round, ch *scheduler.Choice) []poolHold {
	var holds []poolHold
	for _, id := range c.policy.Types[ch.TaskType].ResourcePoolIDs {
		p := r.Pools[id]
		h := poolHold{ID: id, Window: p.WindowStartedAt}
		switch p.Mode {
		case "window":
			h.Amount = ch.Effective.Usage[p.Resource]
			if h.Window == nil {
				h.Window = &r.Now
			}
		case "concurrency":
			h.Amount = 1
		}
		holds = append(holds, h)
	}
	return holds
}

func (c *Core) lockBatch(ctx context.Context, tx *sql.Tx, picks []*scheduler.Choice, o observer) (*lockedBatch, error) {
	b := &lockedBatch{tasks: map[string]scheduler.Task{}, nodes: map[string]bool{}}
	initial := map[string]*scheduler.Choice{}
	var tasks, groups, nodes, pools []string
	for _, ch := range picks {
		initial[ch.TaskID] = ch
		tasks = append(tasks, ch.TaskID)
		groups = append(groups, ch.GroupID)
		nodes = append(nodes, ch.ExecutorID)
		pools = append(pools, c.policy.Types[ch.TaskType].ResourcePoolIDs...)
		b.nodes[ch.ExecutorID] = true
	}
	start := time.Now()
	err := each(ctx, tx, selectTask+" WHERE id=ANY($1::uuid[]) ORDER BY id FOR NO KEY UPDATE", func(row scanner) error {
		task, err := scanTask(row)
		if err != nil {
			return err
		}
		ch := initial[task.ID]
		if c.indexTask(ctx, task, c.forecasts[task.Spec.TaskType]) && task.Status == api.TaskQueued && task.Spec.Group == ch.GroupID && task.Spec.TaskType == ch.TaskType {
			b.tasks[task.ID] = task
		}
		return nil
	}, pq.Array(tasks))
	if err != nil {
		return nil, err
	}
	o.mark("lock_task", start)
	for _, lock := range []struct {
		stage, query string
		ids          []string
	}{
		{"lock_group", "SELECT id FROM scheduler.scheduling_groups WHERE id=ANY($1) ORDER BY id FOR NO KEY UPDATE", groups},
		{"lock_executor", "SELECT id FROM scheduler.executors WHERE id=ANY($1) ORDER BY id FOR SHARE", nodes},
		{"lock_pool", "SELECT id FROM scheduler.resource_pools WHERE id=ANY($1) ORDER BY id FOR NO KEY UPDATE", pools},
	} {
		start = time.Now()
		if _, err := tx.ExecContext(ctx, lock.query, pq.Array(lock.ids)); err != nil {
			return nil, err
		}
		o.mark(lock.stage, start)
	}
	return b, nil
}
