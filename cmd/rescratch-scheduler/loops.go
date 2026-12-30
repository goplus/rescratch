package main

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	eh "github.com/goplus/rescratch/internal/executor/http"
	"github.com/goplus/rescratch/internal/scheduler"
	pg "github.com/goplus/rescratch/internal/scheduler/postgres"
	"golang.org/x/sync/errgroup"
)

const (
	maxSending = 16
	perNode    = 8
	idleCheck  = 100 * time.Millisecond
)

// 容量为 1，连续入队只需唤醒一次。
type signalQueue chan struct{}

func (q signalQueue) notify() {
	select {
	case q <- struct{}{}:
	default:
	}
}

type notifyingSite struct {
	api.ConfiguredSite
	wake signalQueue
}

func (s notifyingSite) SubmitTask(ctx context.Context, spec api.TaskSpec) (api.TaskRef, error) {
	ref, err := s.ConfiguredSite.SubmitTask(ctx, spec)
	if err == nil {
		s.wake.notify()
	}
	return ref, err
}

// 心跳发布的会话与发送计数同时参与下一轮选机。
type nodeState struct {
	id, session string
	sending     int
	retryAt     time.Time
	delay       time.Duration
}

type loops struct {
	core    *pg.Core
	stop    context.CancelCauseFunc
	clients map[string]eh.Client
	wake    signalQueue
	stats   counters
	mu      sync.Mutex // 仅保护节点状态，不跨数据库或网络调用
	nodes   map[string]*nodeState
	guard   sync.Mutex // 预留提交到登记派发编号之间，对账不能抢先封存
	active  map[string]bool
}

func dispatch(ctx context.Context, core *pg.Core, p scheduler.Policy, clients map[string]eh.Client, ids map[string]string, wake signalQueue) error {
	l := &loops{core: core, clients: clients, wake: wake, nodes: map[string]*nodeState{}, active: map[string]bool{}}
	for endpoint := range clients {
		l.nodes[endpoint] = &nodeState{}
	}
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	l.stop = stop
	group, ctx := errgroup.WithContext(ctx)
	for endpoint, client := range clients {
		node := executorRuntime{client: client}
		group.Go(func() error {
			return l.periodic(ctx, "reconcile", time.Second, 10*time.Second, func(call context.Context) error { return l.reconcile(call, endpoint) })
		})
		group.Go(func() error {
			return l.periodic(ctx, "heartbeat", time.Second, 3*time.Second, func(call context.Context) error {
				err := pollExecutor(call, core, p, endpoint, ids[endpoint], &node)
				l.mu.Lock()
				n := l.nodes[endpoint]
				n.id, n.session = node.verified, node.session
				l.mu.Unlock()
				if err != nil {
					return err
				}
				if node.verified == "" {
					return errors.New("节点心跳未通过校验")
				}
				wake.notify()
				return nil
			})
		})
		group.Go(func() error {
			return l.periodic(ctx, "reports", 100*time.Millisecond, 0, func(call context.Context) error {
				l.mu.Lock()
				id := l.nodes[endpoint].id
				l.mu.Unlock()
				if id == "" {
					return nil
				}
				return l.reports(call, endpoint, id)
			})
		})
	}

	group.Go(func() error { return l.decide(ctx) })
	group.Go(func() error { return l.log(ctx) })
	err := group.Wait()
	if errors.Is(context.Cause(ctx), pg.ErrFenced) {
		return pg.ErrFenced
	}
	return err
}

// pullSessions 返回已通过心跳验证的会话，供 Ready 填充器限制到当前可用执行器。
func (l *loops) pullSessions() map[string]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	result := make(map[string]string, len(l.nodes))
	for _, n := range l.nodes {
		if n.id != "" && n.session != "" {
			result[n.id] = n.session
		}
	}
	return result
}

// 各循环单独计时、退避。主权丢失必须通知整个服务退出。
func (l *loops) periodic(ctx context.Context, stage string, interval, timeout time.Duration, run func(context.Context) error) error {
	var backoff time.Duration
	for ctx.Err() == nil {
		start := time.Now()
		var err error
		if timeout > 0 {
			call, cancel := context.WithTimeout(ctx, timeout)
			err = run(call)
			cancel()
		} else {
			// 报告逐条限时，整轮共享截止时间会截断后半批，反复触发退避。
			err = run(ctx)
		}
		l.stats.observe(stage, start)
		if err != nil {
			if err = waitRetry(ctx, &backoff, err); err != nil {
				return err
			}
			continue
		}
		backoff = 0
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(interval):
		}
	}
	return nil
}

// 每个调用方独占 Verified。对账路由会摘除失败的节点，不能与发送协程共用。
func (l *loops) snapshot() (eh.Router, pg.ReserveOptions, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	router := eh.Router{Clients: l.clients, Verified: map[string]string{}}
	opt := pg.ReserveOptions{Sessions: map[string]string{}, Remaining: map[string]int{}, Observe: l.stats.observe}
	total := 0
	for endpoint, n := range l.nodes {
		total += n.sending
		if n.id == "" || time.Now().Before(n.retryAt) {
			continue
		}
		router.Verified[endpoint] = n.id
		if n.sending < perNode {
			opt.Sessions[n.id] = n.session
			opt.Remaining[n.id] = perNode - n.sending
		}
	}
	opt.Limit = maxSending - total
	return router, opt, total
}

type recovery struct {
	eh.Router
	l *loops
}

func (r recovery) Inspect(ctx context.Context, t api.Target, id string) (api.Disposition, error) {
	r.l.guard.Lock()
	busy := r.l.active[id]
	r.l.guard.Unlock()
	if busy {
		return api.Unknown, api.ErrRecoveryDeferred
	}
	// 读取分页后，发送协程可能已经写回并移除了 active 标记。
	pending, err := r.l.core.StillPending(ctx, id)
	if err != nil {
		return api.Unknown, err
	}
	if !pending {
		return api.Unknown, api.ErrRecoveryDeferred
	}
	return r.Router.Inspect(ctx, t, id)
}

func (l *loops) reconcile(ctx context.Context, endpoint string) error {
	router, _, _ := l.snapshot()
	id := router.Verified[endpoint]
	if id == "" {
		return nil
	}
	err := l.core.ReconcileExecutor(ctx, recovery{router, l}, id, l.wake.notify)
	l.mu.Lock()
	defer l.mu.Unlock()
	n := l.nodes[endpoint]
	if n.id == id && router.Verified[endpoint] == "" {
		n.retryLater()
	}
	return err
}

func (l *loops) reserve(ctx context.Context, opt pg.ReserveOptions) ([]*scheduler.Delivery, error) {
	l.guard.Lock()
	defer l.guard.Unlock()
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	ds, err := l.core.ReserveBatch(call, opt)
	l.stats.observe("reserve", start)
	if err != nil {
		return nil, err
	}
	if len(ds) > 0 {
		l.stats.reserved(len(ds), start)
		// 整批登记后才放开对账，避免刚提交的派发被抢先封存。
		l.mu.Lock()
		for _, d := range ds {
			l.active[d.Dispatch.DispatchID] = true
			l.nodes[api.EndpointKey(d.Target.Endpoint)].sending++
		}
		l.mu.Unlock()
	}
	return ds, nil
}

// 只有这个循环增加发送计数，发送协程只归还名额。预留前检查容量即可，无需额外排队。
func (l *loops) decide(ctx context.Context) error {
	var workers sync.WaitGroup
	defer workers.Wait()
	var backoff time.Duration
	for ctx.Err() == nil {
		router, opt, total := l.snapshot()
		switch {
		case total >= maxSending:
			l.stats.stop("global_limit")
		case len(opt.Sessions) == 0:
			l.stats.stop("no_available_node")
		default:
			ds, err := l.reserve(ctx, opt)
			if err != nil {
				if err = waitRetry(ctx, &backoff, err); err != nil {
					return err
				}
				continue
			}
			backoff = 0
			if len(ds) > 0 {
				queued := time.Now()
				for _, d := range ds {
					workers.Go(func() { l.send(ctx, router, d, queued) })
				}
				continue
			}
			l.stats.stop("no_eligible_task")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-l.wake:
		case <-time.After(idleCheck):
		}
	}
	return nil
}

func (l *loops) send(ctx context.Context, router eh.Router, d *scheduler.Delivery, queued time.Time) {
	l.stats.observe("wait_send", queued)
	endpoint := api.EndpointKey(d.Target.Endpoint)
	dispatcher := scheduler.Dispatcher{Outbox: timedStore{l.core, &l.stats}, Adapter: timedRouter{router, &l.stats}}
	_, err := dispatcher.DispatchReserved(ctx, d)
	l.guard.Lock()
	delete(l.active, d.Dispatch.DispatchID)
	l.guard.Unlock()
	l.mu.Lock()
	n := l.nodes[endpoint]
	n.sending--
	if err != nil || d.State != api.Accepted {
		n.retryLater()
	} else if !time.Now().Before(n.retryAt) {
		n.delay = 0
	}
	l.mu.Unlock()
	if err != nil {
		if errors.Is(err, pg.ErrFenced) {
			l.stop(err)
		}
		slog.Warn("派发结果待核对", "endpoint", endpoint, "dispatch_id", d.Dispatch.DispatchID, "error", err)
	}
	l.wake.notify()
}

func (n *nodeState) retryLater() {
	n.delay = min(max(n.delay*2, time.Second), 10*time.Second)
	n.retryAt = time.Now().Add(n.delay)
}
