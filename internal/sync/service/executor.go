package syncservice

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	"github.com/goplus/rescratch/internal/executor/http"
	"github.com/goplus/rescratch/internal/server"
	"github.com/goplus/rescratch/internal/sync/collect"
	"github.com/goplus/rescratch/internal/sync/http"
)

// runExecutor 与旧的整轮执行分支互斥，兼容接口仅允许读取历史记录。
func runExecutor(parent context.Context, cfg config.ExecutorConfig, service synchttp.Service, worker *collect.Worker, legacy http.Handler, listen func(string, string) (net.Listener, error), scheduleToken, readToken string) (err error) {
	node := cfg.Executor
	store := &executor.PostgresStore{DB: service.DB, ExecutorID: node.ID}
	check, done := context.WithTimeout(parent, 5*time.Second)
	defer done()
	var running bool
	err = service.DB.QueryRowContext(check, `SELECT EXISTS(SELECT 1 FROM sync.collection_runs WHERE status='running'),
         (SELECT count(*) FROM (SELECT r.dispatch_json,r.run_snapshot,r.report_status,r.report_payload,r.report_retry_at,r.report_failures,
              i.result_detail,i.stage_input FROM sync.collection_runs r JOIN sync.collection_run_results i USING(run_id) LIMIT 0) q)`).Scan(&running, new(int))
	if err != nil {
		return errors.New("executor database schema or permissions unavailable")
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
	monitor := executor.NewMonitor(ctx, node.ID, service.Workers, node.RxBytesPerSec, node.TxBytesPerSec)
	engine := &executor.Runtime{Store: store, Handlers: handler.Registry(worker.Operations()), PauseOnShutdown: true, ProgressInterval: time.Minute}
	h, err := executorhttp.NewHandler(ctx, executorhttp.Service{Runtime: engine, ScheduleToken: scheduleToken, ReaderToken: readToken, Workers: service.Workers,
		Control: &executorhttp.Control{Heartbeat: monitor.Snapshot, Reports: store, ResultPage: worker.ResultPage}})
	if err != nil {
		return err
	}
	listener, err := listen("tcp", cfg.Server.Listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	cutoverDate := strconv.FormatInt(time.Now().Unix(), 10)
	srv := server.NewHTTPServer(cfg.Server.Listen, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/internal/v1/sync/") {
			w.Header().Set("Deprecation", "@"+cutoverDate)
			if r.Method != http.MethodGet {
				w.Header().Set("Allow", http.MethodGet)
				http.Error(w, "legacy Sync submissions disabled", http.StatusMethodNotAllowed)
				return
			}
			legacy.ServeHTTP(w, r)
			return
		}
		h.ServeHTTP(w, r)
	}))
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
	slog.Info("executor listening", "node", node.ID, "listen", listener.Addr().String(), "slots", service.Workers)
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
