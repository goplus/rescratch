package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	executorapi "github.com/goplus/rescratch/api/executor"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/testpostgres"
	"gopkg.in/yaml.v3"
)

const (
	coreToken   = "executor-test-core"
	readerToken = "executor-test-reader"
)

func executorConfig(t *testing.T) config.ExecutorConfig {
	t.Helper()
	cfg := config.DefaultExecutor()
	cfg.Server.Listen = "127.0.0.1:0"
	cfg.Executor = &config.ExecutorNode{ID: "test-node", RxBytesPerSec: 1000, TxBytesPerSec: 1000}
	t.Setenv(cfg.Auth.ScheduleTokenEnv, coreToken)
	t.Setenv(cfg.Auth.ReaderTokenEnv, readerToken)
	t.Setenv(cfg.Archive.PublisherTokenEnv, "executor-test-publisher")
	return cfg
}

func configArgs(t *testing.T, cfg config.ExecutorConfig) []string {
	t.Helper()
	raw, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "rescratch-executor.yaml")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return []string{"-config", path}
}

func rejectStartup(t *testing.T, cfg config.ExecutorConfig, want string) {
	t.Helper()
	err := run(t.Context(), configArgs(t, cfg), func(string, string) (net.Listener, error) {
		t.Fatal("启动检查失败时不应监听端口")
		return nil, nil
	})
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("启动错误为 %v，预期包含 %q", err, want)
	}
}

func TestStartupValidation(t *testing.T) {
	t.Run("执行器节点配置缺失", func(t *testing.T) {
		cfg := executorConfig(t)
		cfg.Executor = nil
		rejectStartup(t, cfg, "executor configuration is required")
	})
	t.Run("默认查找可执行文件同目录的配置", func(t *testing.T) {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("RESCRATCH_CONFIG", "")
		t.Chdir(t.TempDir())
		err = run(t.Context(), nil, net.Listen)
		var missing *os.PathError
		want := filepath.Join(filepath.Dir(exe), "rescratch-executor.yaml")
		if !errors.Is(err, os.ErrNotExist) || !errors.As(err, &missing) || missing.Path != want {
			t.Fatalf("期望从 %q 读取默认配置，得到 %v", want, err)
		}
	})
	t.Run("拒绝监听所有网卡", func(t *testing.T) {
		cfg := executorConfig(t)
		cfg.Server.Listen = "0.0.0.0:8091"
		rejectStartup(t, cfg, "loopback")
	})
	t.Run("请求间隔超出范围", func(t *testing.T) {
		cfg := executorConfig(t)
		cfg.Collection.RequestsPerSecond = 1e-12
		rejectStartup(t, cfg, "invalid Scratch request rate")
	})
	t.Run("发布令牌缺失或复用", func(t *testing.T) {
		cfg := executorConfig(t)
		for _, token := range []string{"", coreToken, readerToken} {
			t.Setenv(cfg.Archive.PublisherTokenEnv, token)
			rejectStartup(t, cfg, "distinct archive publisher token")
		}
	})
	t.Run("数据库密码未配置", func(t *testing.T) {
		cfg := executorConfig(t)
		t.Setenv(cfg.Database.PasswordEnv, "")
		if err := os.Unsetenv(cfg.Database.PasswordEnv); err != nil {
			t.Fatal(err)
		}
		rejectStartup(t, cfg, "database password environment variable")
	})
}

func TestIncompleteSchema(t *testing.T) {
	// 024 才提供采集报告使用的 related_collection 列。
	db := testpostgres.NewThrough(t, "../../migrations", "023_drop_crawl_state.sql")
	cfg := executorConfig(t)
	cfg.Database = testpostgres.DatabaseConfig(t, db)
	cfg.Database.MaxOpenConns = 20
	rejectStartup(t, cfg, "Executor database schema")
}

func TestExecutorLifecycle(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	// 只写入已结束的历史轮次，避免启动后触发外部采集。
	id := uuid.New()
	if _, err := db.ExecContext(t.Context(), `INSERT INTO sync.collection_runs
		(run_id,config_path,configured_project_count,status,started_at,finished_at,requested_rps,worker_count)
		VALUES ($1,'fixture',1,'succeeded',now(),now(),1,1)`, id); err != nil {
		t.Fatal(err)
	}
	cfg := executorConfig(t)
	cfg.Database = testpostgres.DatabaseConfig(t, db)
	cfg.Database.MaxOpenConns = 20
	t.Run("调度与只读令牌不能相同", func(t *testing.T) {
		t.Setenv(cfg.Auth.ReaderTokenEnv, coreToken)
		rejectStartup(t, cfg, "service tokens")
	})
	t.Run("返回监听失败的原因", func(t *testing.T) {
		failed := errors.New("测试端口已占用")
		err := run(t.Context(), configArgs(t, cfg), func(string, string) (net.Listener, error) {
			return nil, failed
		})
		if !errors.Is(err, failed) {
			t.Fatalf("监听错误为 %v，预期 %v", err, failed)
		}
	})

	cfg.Scratch.FixtureURL = "https://localhost"
	args := configArgs(t, cfg)
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	ready := make(chan string, 1)
	stopped := make(chan error, 1)
	go func() {
		stopped <- run(ctx, args, func(network, address string) (net.Listener, error) {
			l, err := net.Listen(network, address)
			if err == nil {
				ready <- l.Addr().String()
			}
			return l, err
		})
	}()
	var baseURL string
	select {
	case address := <-ready:
		baseURL = "http://" + address
	case err := <-stopped:
		t.Fatalf("服务在监听前退出: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer func() {
		stop()
		select {
		case err := <-stopped:
			if err != nil {
				t.Errorf("服务退出失败: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Error("取消后服务未按时退出")
		}
	}()

	// 旧客户端应能通过新入口读取同一条轮次记录。
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+executorapi.HistoryRunsPath+"/"+id.String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+readerToken)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var runInfo executorapi.CollectionRunSummaryResponse
	if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(&runInfo) != nil || runInfo.Status != "succeeded" || runInfo.ConfiguredProjectCount != 1 {
		t.Fatalf("读取历史轮次失败: %s, %+v", response.Status, runInfo)
	}
	for _, tc := range []struct {
		method, token string
		want          int
	}{
		{http.MethodGet, "", http.StatusUnauthorized},
		{http.MethodGet, coreToken, http.StatusOK},
		{http.MethodGet, readerToken, http.StatusOK},
		{http.MethodPost, readerToken, http.StatusForbidden},
	} {
		req, err := http.NewRequestWithContext(ctx, tc.method, baseURL+executorapi.HistoryRunsPath, nil)
		if err != nil {
			t.Fatal(err)
		}
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s %s 返回 %d，预期 %d", tc.method, executorapi.HistoryRunsPath, resp.StatusCode, tc.want)
		}
	}
}
