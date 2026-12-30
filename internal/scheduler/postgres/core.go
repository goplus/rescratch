package postgres

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

// Core 保存一个实例的派生索引，跨实例仲裁由数据库负责。
type Core struct {
	db           *sql.DB                       // 调度专用连接池
	policy       scheduler.Policy              // 固定的类型绑定和评分规则
	mu           sync.Mutex                    // 只保护本实例的队列与游标
	queue        *scheduler.Queue              // 等待任务的内存索引
	ready        *scheduler.ReadyQueue         // 已完成排序、等待 Pull 的热路径队列
	epoch        atomic.Int64                  // 接管时领取的调度代次
	forecasts    map[string]scheduler.Forecast // 当前等待队列采用的校准系数
	nextForecast time.Time                     // 下一次向等待队列发布校准系数的时刻
	pricing      pricingIndex                  // 等待任务的原始估价输入，不保存载荷
	pushMu       sync.Mutex
	pushIdem     map[string]pushResult
	pullIdem     map[string]pullResult
	cursor       int64 // 已应用的最后一条事件序号
}

func NewCore(db *sql.DB, p scheduler.Policy) (*Core, error) {
	if db == nil {
		return nil, errors.New("missing scheduler database")
	}
	if p.LeaseTTL == 0 {
		p.LeaseTTL = p.HeartbeatTTL
	}
	if p.LeaseTTL < time.Microsecond {
		return nil, errors.New("invalid scheduler lease duration")
	}
	if p.MaxAttempts < 0 {
		return nil, errors.New("negative scheduler attempt limit")
	}
	if p.MaxAttempts == 0 {
		p.MaxAttempts = 3
	}
	p.Types = maps.Clone(p.Types)
	for kind, t := range p.Types {
		t.ResourcePoolIDs = slices.Clone(t.ResourcePoolIDs)
		slices.Sort(t.ResourcePoolIDs)
		for i, id := range t.ResourcePoolIDs {
			if id == "" || (i > 0 && t.ResourcePoolIDs[i-1] == id) {
				return nil, errors.New("empty or duplicate pool binding")
			}
		}
		t.Defaults.Usage = maps.Clone(t.Defaults.Usage)
		p.Types[kind] = t
	}
	p.Capacities = maps.Clone(p.Capacities)
	for id, v := range p.Capacities {
		v.Usage = maps.Clone(v.Usage)
		p.Capacities[id] = v
	}
	if _, err := scheduler.NewQueue(p); err != nil {
		return nil, err
	}
	return &Core{db: db, policy: p, ready: scheduler.NewReadyQueue(), pushIdem: make(map[string]pushResult), pullIdem: make(map[string]pullResult)}, nil
}

// ReadyQueue 返回当前 Core 的内存领取队列。调度填充器负责按顺序写入，Pull 只读取它。
func (c *Core) ReadyQueue() *scheduler.ReadyQueue { return c.ready }

type scanner interface{ Scan(...any) error }

func each(ctx context.Context, tx *sql.Tx, query string, visit func(scanner) error, args ...any) error {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err = visit(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// 首次只装入等待行，之后按事件查找变动任务。先读上界再查当前行，
// 并发提交的较新版本即使提前读到，也会在下一轮幂等覆盖。
func (c *Core) refresh(ctx context.Context, tx *sql.Tx) error {
	var end int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(max(sequence),0) FROM scheduler.events`).Scan(&end); err != nil {
		return err
	}
	// 仅登记发生变化的类型。存量任务分轮重估，新增和锁后复核直接采用最新系数。
	var changed []string
	now := time.Now()
	if c.queue == nil || !now.Before(c.nextForecast) || (len(c.forecasts) == 0 && end != c.cursor) {
		forecasts, kinds, err := readForecasts(ctx, tx, c.forecasts)
		if err != nil {
			return err
		}
		c.forecasts, changed = forecasts, kinds
		c.nextForecast = now.Add(30 * time.Second)
	}
	if c.queue != nil {
		c.pricing.invalidate(changed)
		c.reprice(ctx)
	}
	if c.queue != nil && end == c.cursor {
		return nil
	}
	query := selectTask + ` WHERE status IN ('queued','ready')`
	var args []any
	if c.queue == nil {
		var err error
		c.pricing = newPricingIndex()
		c.queue, err = scheduler.NewQueue(c.policy)
		if err != nil {
			return err
		}
	} else {
		query = selectTask + ` WHERE id IN (
   SELECT task_id FROM scheduler.events WHERE sequence>$1 AND sequence<=$2 AND task_id IS NOT NULL)`
		args = []any{c.cursor, end}
	}
	if err := each(ctx, tx, query, func(row scanner) error {
		t, err := scanTask(row)
		if err != nil {
			return err
		}
		if t.Status == api.TaskReady {
			return nil
		}
		c.indexTask(ctx, t, c.forecasts[t.Spec.TaskType])
		return nil
	}, args...); err != nil {
		return err
	}
	c.cursor = end
	return nil
}

// 只隔离估价失败的单条记录。读取、解码和事务错误仍由调用方处理。
func (c *Core) indexTask(ctx context.Context, t scheduler.Task, forecast scheduler.Forecast) bool {
	if t.Status == api.TaskQueued {
		c.pricing.put(t)
	} else {
		c.pricing.remove(t.ID)
	}
	return c.rankTask(ctx, t, forecast)
}

func (c *Core) rankTask(ctx context.Context, t scheduler.Task, forecast scheduler.Forecast) bool {
	missing, err := c.queue.Upsert(t, forecast)
	if err != nil {
		c.queue.Quarantine(t)
		slog.WarnContext(ctx, "scheduler task isolated", "task_id", t.ID, "task_type", t.Spec.TaskType, "error", err)
		return false
	}
	if len(missing) != 0 {
		slog.WarnContext(ctx, "scheduler estimate missing", "task_id", t.ID, "metrics", missing)
		return false
	}
	return true
}

func (c *Core) lockState(ctx context.Context, tx *sql.Tx) (scheduler.SchedulerState, error) {
	var s scheduler.SchedulerState
	err := tx.QueryRowContext(ctx, `SELECT scope_id,normal_dispatch_count,emergency_credit,emergency_credit_limit,
  emergency_ratio,urgent_slack_ms,dispatch_delay_guard_ms,leader_epoch,estimator_alpha,ratio_min,ratio_max
  FROM scheduler.scheduler_state WHERE scope_id='default' FOR NO KEY UPDATE`).Scan(
		&s.ScopeID, &s.NormalDispatchCount, &s.EmergencyCredit, &s.EmergencyCreditLimit,
		&s.EmergencyRatio, &s.UrgentSlackMS, &s.DispatchDelayGuardMS, &s.LeaderEpoch, &s.EstimatorAlpha, &s.RatioMin, &s.RatioMax)
	if err == nil && s.LeaderEpoch != c.epoch.Load() {
		return s, ErrFenced
	}
	return s, err
}

// KEY SHARE 允许心跳、普通回执与派发并行。接管用 FOR UPDATE 等待所有旧代次事务结束。
func (c *Core) guardEpoch(ctx context.Context, tx *sql.Tx) (scheduler.SchedulerState, error) {
	var s scheduler.SchedulerState
	err := tx.QueryRowContext(ctx, `SELECT leader_epoch,estimator_alpha,ratio_min,ratio_max FROM scheduler.scheduler_state
 WHERE scope_id='default' FOR KEY SHARE`).Scan(&s.LeaderEpoch, &s.EstimatorAlpha, &s.RatioMin, &s.RatioMax)
	if err == nil && s.LeaderEpoch != c.epoch.Load() {
		return s, ErrFenced
	}
	return s, err
}

func readRound(ctx context.Context, tx *sql.Tx, s scheduler.SchedulerState, sessions map[string]string) (scheduler.Round, error) {
	r := scheduler.Round{
		State:     s,
		Groups:    make(map[string]scheduler.GroupState),
		Pools:     make(map[string]scheduler.ResourcePool),
		Unsettled: make(map[string]bool),
	}
	occupied := make(map[string]int)
	err := each(ctx, tx, `SELECT a.task_id,t.group_id,a.executor_id FROM scheduler.task_attempts a
 JOIN scheduler.tasks t ON t.id=a.task_id WHERE a.settled_at IS NULL`, func(row scanner) error {
		var id, group, node string
		if err := row.Scan(&id, &group, &node); err != nil {
			return err
		}
		r.Unsettled[id] = true
		occupied[node]++
		g := r.Groups[group]
		g.Occupied++
		r.Groups[group] = g
		return nil
	})
	if err != nil {
		return r, err
	}
	err = each(ctx, tx, selectGroup, func(row scanner) error {
		g, err := scanGroup(row)
		if err == nil {
			r.Groups[g.ID] = scheduler.GroupState{SchedulingGroup: g, Occupied: r.Groups[g.ID].Occupied}
		}
		return err
	})
	if err != nil {
		return r, err
	}
	err = each(ctx, tx, selectPool, func(row scanner) error {
		p, err := scanPool(row)
		if err == nil {
			r.Pools[p.ID] = p
		}
		return err
	})
	if err != nil {
		return r, err
	}
	loads, err := readLoads(ctx, tx)
	if err != nil {
		return r, err
	}
	err = each(ctx, tx, selectExecutor+` WHERE enabled AND last_heartbeat_at IS NOT NULL`, func(row scanner) error {
		e, err := scanExecutor(row)
		if err == nil && (sessions == nil || e.SessionID != nil && sessions[e.ID] == *e.SessionID) {
			r.Executors = append(r.Executors, scheduler.ExecutorState{Executor: e, Occupied: occupied[e.ID], Smoothed: loads[e.ID]})
		}
		return err
	})
	if err != nil {
		return r, err
	}
	err = tx.QueryRowContext(ctx, "SELECT clock_timestamp()").Scan(&r.Now)
	return r, err
}
