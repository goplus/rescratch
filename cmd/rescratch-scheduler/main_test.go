package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	executorapi "github.com/goplus/rescratch/api/executor"
	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
	executorhttp "github.com/goplus/rescratch/internal/executor/http"
	schedulerpg "github.com/goplus/rescratch/internal/scheduler/postgres"
	"github.com/goplus/rescratch/internal/scheduler/siteconfig"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestRunRequiresConfiguration(t *testing.T) {
	if err := run(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "-config is required") {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"unexpected"}); err == nil {
		t.Fatal("accepted positional argument")
	}
}

func TestRunValidatesConfigurationBeforeDatabase(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "scheduler.yaml")
	if err := os.WriteFile(path, []byte("scheduler:\n  fairness_window: -1s\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"-config", path}); err == nil || !strings.Contains(err.Error(), "scheduler") {
		t.Fatal(err)
	}
}

func TestRunRequiresDatabaseURLAfterConfig(t *testing.T) {
	path := filepath.Join("..", "..", "config", "scheduler.example.yaml")
	t.Setenv("DATABASE_URL", "")
	if err := run(context.Background(), []string{"-config", path}); err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatal(err)
	}
}

func TestApplyConfigValidatesArgumentsAndDatabase(t *testing.T) {
	if err := run(t.Context(), []string{"config", "apply"}); err == nil || !strings.Contains(err.Error(), "-config is required") {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "scheduler.yaml")
	if err := os.WriteFile(path, []byte("scheduler:\n  fairness_window: -1s\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"config", "apply", "-config", path}); err == nil || !strings.Contains(err.Error(), "scheduler") {
		t.Fatal(err)
	}
	valid := filepath.Join("..", "..", "config", "scheduler.example.yaml")
	t.Setenv("DATABASE_URL", "")
	if err := run(t.Context(), []string{"config", "apply", "-config", valid}); err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatal(err)
	}
}

func TestTerminalReportAndRetryCancellation(t *testing.T) {
	for _, state := range []schedulerapi.AttemptStatus{schedulerapi.AttemptSucceeded, schedulerapi.AttemptFailed, schedulerapi.AttemptCancelled} {
		if !terminalReport(state) {
			t.Fatalf("终态未识别: %s", state)
		}
	}
	if terminalReport(schedulerapi.AttemptRunning) {
		t.Fatal("运行中报告被当成终态")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	backoff := time.Second
	if err := waitRetry(ctx, &backoff, errors.New("temporary")); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func schedulerDatabase(t *testing.T) (*sql.DB, string) {
	t.Helper()
	cfgPath := filepath.Join("..", "..", "config", "scheduler.example.yaml")
	cfg, err := config.LoadScheduler(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	db := testpostgres.New(t, "../../migrations")
	if err := schedulerpg.Bootstrap(t.Context(), db, siteconfig.FromConfig(cfg)); err != nil {
		t.Fatal(err)
	}

	dsn := os.Getenv("TEST_DATABASE_URL")
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	var name string
	if err := db.QueryRowContext(t.Context(), `SELECT current_database()`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	t.Setenv("DATABASE_URL", u.String())
	if err = run(t.Context(), []string{"config", "apply", "-config", cfgPath}); err != nil {
		t.Fatal(err)
	}
	return db, cfgPath
}

func TestRunPerformsHeartbeatRegistrationAndStops(t *testing.T) {
	db, cfgPath := schedulerDatabase(t)
	// 让新进程的首次注册失败，下一次心跳必须重新注册，才能接受从 1 开始的序号。
	if _, err := db.Exec(`CREATE SEQUENCE registration_count;
 CREATE FUNCTION fail_second_registration() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
 IF nextval('registration_count')=2 THEN RAISE EXCEPTION 'temporary registration failure'; END IF;
 RETURN NEW;
 END $$;
 CREATE TRIGGER fail_second BEFORE INSERT ON scheduler.executors
 FOR EACH ROW EXECUTE FUNCTION fail_second_registration()`); err != nil {
		t.Fatal(err)
	}
	var calls, quarantined atomic.Int32
	var cancel context.CancelFunc
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case executorapi.HeartbeatPath:
			n := calls.Add(1)
			if n == 1 {
				w.WriteHeader(503)
				return
			}
			process := "process"
			if n > 2 {
				process = "restarted"
			}
			cpu, memory, rx, tx, slots := int64(1000), int64(1024), int64(1000), int64(1000), int64(1)
			_ = json.NewEncoder(w).Encode(schedulerapi.ExecutorSnapshot{ExecutorID: "node", SessionID: process, Sequence: 1, State: schedulerapi.ExecutorReady,
				Capacity:  schedulerapi.ExecutorResources{CPUMillis: &cpu, MemoryBytes: &memory, RxBytesPerSec: &rx, TxBytesPerSec: &tx, Slots: &slots},
				SampledAt: time.Now().UTC(), SampleWindowMS: 1000})
		case executorapi.ConfirmPath:
			var ack executorapi.Confirmation
			if err := json.NewDecoder(r.Body).Decode(&ack); err != nil || !ack.Quarantine {
				t.Error("错误报告不应确认为成功", ack, err)
			}
			quarantined.Add(1)
			_ = json.NewEncoder(w).Encode(ack)
		case executorapi.ReportsPath:
			if calls.Load() == 2 && quarantined.Load() == 0 {
				// 五条无效报告不能在调度循环内逐条等待退避。
				reports := make([]schedulerapi.ExecutionReport, 5)
				for i := range reports {
					reports[i].State = schedulerapi.AttemptRunning
					reports[i].Sequence = int64(i + 1)
				}
				reports[4].State = schedulerapi.AttemptSucceeded
				_ = json.NewEncoder(w).Encode(reports)
				return
			}
			_, _ = w.Write([]byte("[]"))
			if calls.Load() >= 4 {
				go func() { time.Sleep(100 * time.Millisecond); cancel() }()
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	t.Setenv("RESCRATCH_SCHEDULER_SITE_TOKEN", "private-site-test-token")
	err := run(ctx, []string{"-config", cfgPath, "-listen", "127.0.0.1:0", "-executor-url", server.URL, "-executor-token", "scheduler-token-123456"})
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var attempts int
	if err := db.QueryRow("SELECT last_value FROM registration_count").Scan(&attempts); err != nil || attempts != 3 || quarantined.Load() != 5 {
		t.Fatal(attempts, quarantined.Load(), err)
	}
	var n int
	if err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM scheduler.executors WHERE id='node'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("executor registration count=%d err=%v", n, err)
	}
}

func TestRetryStopsOnLostLeadershipAndShutdown(t *testing.T) {
	var delay time.Duration
	if err := waitRetry(t.Context(), &delay, schedulerpg.ErrFenced); !errors.Is(err, schedulerpg.ErrFenced) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := waitRetry(ctx, &delay, errors.New("暂时不可用")); !errors.Is(err, context.DeadlineExceeded) || delay != time.Second {
		t.Fatal(err, delay)
	}
	if err := run(t.Context(), []string{"-bad"}); err == nil {
		t.Fatal("接受未知选项")
	}
	t.Setenv("DATABASE_URL", "postgres://invalid.invalid:bad/db")
	if err := run(t.Context(), []string{"-config", "../../config/scheduler.example.yaml"}); err == nil || !strings.Contains(err.Error(), "database") {
		t.Fatal(err)
	}
}

func TestRunMultipleExecutors(t *testing.T) {
	db, path := schedulerDatabase(t)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var ready atomic.Int32
	var nodes strings.Builder
	nodes.WriteString("scheduler:\n  executors:\n")
	for _, id := range []string{"A", "B"} {
		token := "scheduler-node-test-" + id
		env := "TEST_EXECUTOR_" + id
		t.Setenv(env, token)
		var counted atomic.Bool
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") != "Bearer "+token {
				t.Errorf("节点 %s 令牌错误", id)
			}
			switch r.URL.Path {
			case executorapi.HeartbeatPath:
				n := calls.Add(1)
				node := id
				if n == 1 && id == "A" {
					node = "unexpected"
				}
				slots := int64(2)
				h := schedulerapi.ExecutorSnapshot{ExecutorID: node, SessionID: "process-" + id, Sequence: int64(n), State: schedulerapi.ExecutorReady, SampledAt: time.Now().UTC().Add(-time.Second), SampleWindowMS: 1000}
				if n != 1 || id != "B" {
					h.Capacity.Slots = &slots
				}
				_ = json.NewEncoder(w).Encode(h)
			case executorapi.ReportsPath:
				if calls.Load() == 1 {
					t.Error("无效心跳触发了报告读取")
				}
				if id == "A" {
					http.Error(w, "暂时不可用", 503)
				} else {
					_, _ = w.Write([]byte("[]"))
				}
				if counted.CompareAndSwap(false, true) && ready.Add(1) == 2 {
					cancel()
				}
			default:
				t.Errorf("未预期的路径 %s", r.URL.Path)
			}
		}))
		t.Cleanup(srv.Close)
		fmt.Fprintf(&nodes, "    - {id: %s, endpoint: %s/, token_env: %s}\n", id, srv.URL, env)
	}
	cfg := filepath.Join(t.TempDir(), "multi.yaml")
	if err := os.WriteFile(cfg, []byte(strings.Replace(string(raw), "scheduler:\n", nodes.String(), 1)), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"-config", cfg, "-listen", "127.0.0.1:0"}
	t.Run("缺少第二个节点令牌", func(t *testing.T) {
		t.Setenv("TEST_EXECUTOR_B", "")
		if err := run(ctx, args); err == nil || !strings.Contains(err.Error(), "executor client") {
			t.Fatal(err)
		}
	})
	t.Setenv("RESCRATCH_SCHEDULER_SITE_TOKEN", os.Getenv("TEST_EXECUTOR_B"))
	if err := run(ctx, args); err == nil || !strings.Contains(err.Error(), "distinct") {
		t.Fatal("未拒绝与第二个节点共用的站点令牌", err)
	}
	t.Setenv("RESCRATCH_SCHEDULER_SITE_TOKEN", "private-site-test-token")
	if err := run(ctx, args); err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var total, active int
	if err := db.QueryRow("SELECT count(*),count(*) FILTER (WHERE id IN ('A','B') AND last_heartbeat_at IS NOT NULL) FROM scheduler.executors").Scan(&total, &active); err != nil || total != 2 || active != 2 || ready.Load() != 2 {
		t.Fatal(total, active, ready.Load(), err)
	}
}

func TestPollStopsAfterTakeover(t *testing.T) {
	db, _ := schedulerDatabase(t)
	ctx := t.Context()
	p, err := schedulerpg.PublishedPolicy(ctx, db, 15*time.Second, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	core, err := schedulerpg.NewCore(db, p)
	if err != nil {
		t.Fatal(err)
	}
	if err = core.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != executorapi.HeartbeatPath {
			t.Error("失去主权后仍读取报告")
		}
		slots := int64(1)
		_ = json.NewEncoder(w).Encode(schedulerapi.ExecutorSnapshot{ExecutorID: "node", SessionID: "proc", Sequence: 1, State: schedulerapi.ExecutorReady, Capacity: schedulerapi.ExecutorResources{Slots: &slots}, SampledAt: time.Now().UTC(), SampleWindowMS: 1000})
	}))
	defer srv.Close()
	next, err := schedulerpg.NewCore(db, p)
	if err != nil {
		t.Fatal(err)
	}
	if err = next.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	client := executorhttp.Client{BaseURL: srv.URL, Token: "scheduler-token-123456", HTTP: srv.Client()}
	node := executorRuntime{client: client, id: "node", session: "old", processSession: "proc"}
	if err := pollExecutor(ctx, core, p, srv.URL, "node", &node); !errors.Is(err, schedulerpg.ErrFenced) {
		t.Fatal("旧会话心跳", err)
	}
	timeout, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err := dispatch(timeout, core, p, map[string]executorhttp.Client{srv.URL: client}, map[string]string{srv.URL: "node"}, make(signalQueue, 1)); !errors.Is(err, schedulerpg.ErrFenced) {
		t.Fatal("旧主节点注册", err)
	}
}

func TestWaitForSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct{ ahead, want time.Duration }{
			{-time.Second, 0}, {0, 0}, {5 * time.Millisecond, 5 * time.Millisecond}, {50 * time.Millisecond, 50 * time.Millisecond}, {51 * time.Millisecond, 0},
		} {
			start := time.Now()
			err := waitForSample(t.Context(), start.Add(tc.ahead))
			if err != nil || time.Since(start) != tc.want {
				t.Fatalf("ahead %v: elapsed %v, err %v", tc.ahead, time.Since(start), err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := waitForSample(ctx, time.Now().Add(time.Millisecond)); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

func TestReadyRefillLoop(t *testing.T) {
	db, _ := schedulerDatabase(t)
	p, err := schedulerpg.PublishedPolicy(t.Context(), db, 15*time.Second, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	core, err := schedulerpg.NewCore(db, p)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.ReadyQueueConfig{Enabled: true, LowWatermark: 1, TargetWatermark: 2, BatchSize: 1, MaxSize: 2}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	wake := make(signalQueue, 1)
	done := make(chan error, 1)
	go func() { done <- refillReady(ctx, core, cfg, wake) }()
	select {
	case <-wake:
	case err := <-done:
		t.Fatal("填充循环提前结束", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE scheduler.scheduler_state SET leader_epoch=leader_epoch+1"); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	if err := refillReady(ctx, core, cfg, wake); !errors.Is(err, schedulerpg.ErrFenced) {
		t.Fatal("主权变更后应退出", err)
	}
}
