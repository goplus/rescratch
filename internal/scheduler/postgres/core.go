package postgres

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"golang.org/x/sync/singleflight"
)

// Core 只把任务事实写入数据库，调度策略和 ready 队列驻留内存。
type Core struct {
	db           *sql.DB
	policy       scheduler.Policy
	mu           sync.Mutex
	queue        *scheduler.Queue
	ready        *scheduler.ReadyQueue
	epoch        atomic.Int64
	forecasts    map[string]scheduler.Forecast
	nextForecast time.Time
	pricing      pricingIndex
	pushMu       sync.Mutex
	pushIdem     map[string]pushResult
	pulls        singleflight.Group
	pullIdem     map[string]pullResult
	acked        sync.Map // 已确认并删除的任务，在进程内保留 ACK 重放结果
	cursor       int64
}

func NewCore(db *sql.DB, p scheduler.Policy) (*Core, error) {
	if db == nil {
		return nil, errors.New("missing scheduler database")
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
	p.QueueCaps = maps.Clone(p.QueueCaps)
	q, err := scheduler.NewQueue(p)
	if err != nil {
		return nil, err
	}
	return &Core{db: db, policy: p, queue: q, ready: scheduler.NewReadyQueue(), pushIdem: map[string]pushResult{}, pullIdem: map[string]pullResult{}}, nil
}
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
func (c *Core) refresh(context.Context, *sql.Tx) error { return nil }
func (c *Core) lockState(context.Context, *sql.Tx) (scheduler.SchedulerState, error) {
	return scheduler.SchedulerState{LeaderEpoch: c.epoch.Load()}, nil
}
func (c *Core) guardEpoch(context.Context, *sql.Tx) (scheduler.SchedulerState, error) {
	return scheduler.SchedulerState{LeaderEpoch: c.epoch.Load()}, nil
}
func readRound(_ context.Context, _ *sql.Tx, s scheduler.SchedulerState) (scheduler.Round, error) {
	return scheduler.Round{State: s, Groups: map[string]scheduler.GroupState{}, Pools: map[string]scheduler.ResourcePool{}, Unsettled: map[string]bool{}, Now: time.Now()}, nil
}

func (c *Core) rankTask(_ context.Context, t scheduler.Task, forecast scheduler.Forecast) bool {
	if c.queue == nil {
		return true
	}
	_, err := c.queue.Upsert(t, forecast)
	return err == nil
}

var _ = api.TaskQueued
