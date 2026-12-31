package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net"
	"net/http"

	"errors"
	api "github.com/goplus/rescratch/api/scheduler"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/goplus/rescratch/config"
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

func schedulerDatabase(t *testing.T) (*sql.DB, string) {
	t.Helper()
	t.Skip("旧数据库策略表测试已由 YAML 策略测试替代")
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

func TestReadyRefillLoop(t *testing.T) {
	db, _ := schedulerDatabase(t)
	p, err := schedulerpg.PublishedPolicy(t.Context(), db, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	core, err := schedulerpg.NewCore(db, p)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.ReadyQueueConfig{LowWatermark: 1, TargetWatermark: 2, BatchSize: 1, MaxSize: 2}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- refillReady(ctx, core, cfg) }()
	time.Sleep(150 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE scheduler.scheduler_state SET leader_epoch=leader_epoch+1"); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	if err := refillReady(ctx, core, cfg); !errors.Is(err, schedulerpg.ErrFenced) {
		t.Fatal("主权变更后应退出", err)
	}
}

// 只启动 Core，执行器通过令牌和自选会话领取，无需启动回调服务。
func TestRunPullPush(t *testing.T) {
	db, path := schedulerDatabase(t)
	const token = "executor-token-for-test"
	t.Setenv("RESCRATCH_SCHEDULER_SITE_TOKEN", "site-token-for-test")
	args := []string{"-config", path}
	t.Setenv("RESCRATCH_EXECUTOR_MAIN_TOKEN", "")
	if err := run(t.Context(), args); err == nil {
		t.Fatal("缺少令牌")
	}
	t.Setenv("RESCRATCH_EXECUTOR_MAIN_TOKEN", token)
	site, err := schedulerpg.OpenSite(t.Context(), db, "scratch", "scratch-discovery")
	if err != nil {
		t.Fatal(err)
	}
	ref, err := site.SubmitTask(t.Context(), api.TaskSpec{Submitter: "scratch", Group: "scratch-discovery", TaskType: "scratch.project.metadata.v1", WorkKey: "first", ExpectedValue: 10, Payload: json.RawMessage(`{"project_id":42}`), EligibleAt: time.Now().Add(-time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx, append(args, "-listen", addr)) }()
	post := func(route string, body, result any) {
		t.Helper()
		data, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		for {
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+route, bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+token)
			req.Header.Set("X-Executor-Session", "process-1")
			req.Header.Set("Idempotency-Key", route)
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				select {
				case err := <-done:
					t.Fatal(err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(20 * time.Millisecond):
					continue
				}
			}
			defer res.Body.Close()
			if res.StatusCode != 200 {
				t.Fatal(res.Status)
			}
			if err = json.NewDecoder(res.Body).Decode(result); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	var pulled api.PullResponse
	post(api.ExecutorPullPath, api.PullRequest{MaxItems: 5, WaitMS: 3000}, &pulled)
	if len(pulled.Items) != 1 || pulled.Items[0].ItemID != ref.TaskID || pulled.Items[0].ProjectID != 42 {
		t.Fatal(pulled)
	}
	var pushed api.PushResponse
	post(api.ExecutorPushPath, api.PushRequest{Reports: []api.PushReport{{ItemID: ref.TaskID, LeaseID: pulled.Items[0].LeaseID, State: api.PushSucceeded}}}, &pushed)
	if len(pushed.Accepted) != 1 {
		t.Fatal(pushed)
	}
	cancel()
	if err = <-done; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
