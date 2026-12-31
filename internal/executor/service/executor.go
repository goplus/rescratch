package service

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/collect"
	"github.com/goplus/rescratch/internal/executor/handler"
	"github.com/goplus/rescratch/internal/executor/history"
	executorhttp "github.com/goplus/rescratch/internal/executor/http"
	"github.com/goplus/rescratch/internal/server"
)

// runExecutor 启动唯一的 Executor HTTP 入口。
func runExecutor(parent context.Context, cfg Config, db *sql.DB, worker *collect.Worker, listen func(string, string) (net.Listener, error), scheduleToken, readToken string) (err error) {
	if cfg.Executor == nil {
		return errors.New("executor configuration is required")
	}
	node := cfg.Executor
	store := &executor.PostgresStore{DB: db, ExecutorID: node.ID}
	check, done := context.WithTimeout(parent, 5*time.Second)
	defer done()
	var running bool
	err = db.QueryRowContext(check, `SELECT EXISTS(SELECT 1 FROM sync.collection_runs WHERE status='running'),
         (SELECT count(*) FROM (SELECT r.dispatch_json,r.run_snapshot,r.report_status,r.report_payload,r.report_retry_at,r.report_failures,
              i.result_detail,i.stage_input FROM sync.collection_runs r JOIN sync.collection_run_results i USING(run_id) LIMIT 0) q)`).Scan(&running, new(int))
	if err != nil {
		return errors.New("Executor database schema or permissions unavailable")
	}
	if running {
		return errors.New("finish active Sync run before enabling executor")
	}
	done()
	ctx, release, err := store.LockNode(parent)
	if err != nil {
		return err
	}
	defer release()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	control := &executorhttp.Control{ResultPage: worker.ResultPage}
	engine := &executor.Runtime{Store: store, Handlers: handler.Registry(worker.Operations()), PauseOnShutdown: true}
	if node.SchedulerURL == "" {
		engine.ProgressInterval = time.Minute
		control.Heartbeat = executor.NewMonitor(ctx, node.ID, cfg.Collection.Workers, node.RxBytesPerSec, node.TxBytesPerSec).Snapshot
		control.Reports = store
	}
	historyService := &history.Service{DB: db}
	h, err := executorhttp.NewHandler(ctx, executorhttp.Service{PullOnly: node.SchedulerURL != "", Runtime: engine, ScheduleToken: scheduleToken, ReaderToken: readToken, Workers: cfg.Collection.Workers, History: historyService,
		Control: control})
	if err != nil {
		return err
	}
	listener, err := listen("tcp", cfg.Server.Listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	srv := server.NewHTTPServer(cfg.Server.Listen, server.WithHealth(h, db.PingContext))
	defer func() {
		stop()
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if e := srv.Shutdown(cleanup); e != nil {
			_ = srv.Close()
			err = errors.Join(err, e)
		}
		err = errors.Join(err, h.Shutdown(cleanup))
	}()
	if err = h.Recover(ctx, store); err != nil {
		return err
	}
	pullErr := make(chan error, 1)
	if node.SchedulerURL != "" {
		client := newPullClient(node.SchedulerURL, scheduleToken)
		var wg sync.WaitGroup
		wg.Go(func() {
			if err := client.pull(ctx, h, cfg.Collection.Workers); err != nil {
				pullErr <- err
			}
		})
		wg.Go(func() { client.push(ctx, store) })
		defer func() { stop(); wg.Wait() }()
	}
	slog.Info("executor listening", "node", node.ID, "listen", listener.Addr().String(), "slots", cfg.Collection.Workers)
	closed := make(chan error, 1)
	go func() { closed <- srv.Serve(listener) }()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			if parent.Err() == nil {
				return errors.New("executor lost database node lock")
			}
			return nil
		case e := <-pullErr:
			return e
		case e := <-closed:
			if errors.Is(e, http.ErrServerClosed) {
				return nil
			}
			return e
		case <-tick.C:
			if e := h.Recover(ctx, store); e != nil && ctx.Err() == nil {
				slog.Error("executor recovery deferred", "node", node.ID, "error", e)
			}
		}
	}
}
