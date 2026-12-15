package main

import (
	"context"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/sync"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/testpostgres"
	"gopkg.in/yaml.v3"
)

const scheduleToken = "scheduler-test-token"

func setEnvironment(t *testing.T, cfg config.SyncConfig) {
	t.Helper()
	t.Setenv(cfg.Archive.PublisherTokenEnv, "storage-test-token")
	t.Setenv(cfg.Auth.ScheduleTokenEnv, scheduleToken)
	t.Setenv(cfg.Auth.ReaderTokenEnv, "reporting-test-token")
}

func writeSyncConfig(t *testing.T, cfg config.SyncConfig) string {
	t.Helper()
	raw, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "rescratch-sync.yaml")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestStartupValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*config.SyncConfig)
		args   []string
		env    func(*testing.T, config.SyncConfig)
		want   string
	}{
		{"public bind", func(c *config.SyncConfig) { c.Server.Listen = "0.0.0.0:8091" }, nil, nil, "loopback"},
		{"plain HTTP archive", func(c *config.SyncConfig) { c.Archive.URL = "http://localhost:8080" }, nil, nil, "database startup check"},
		{"private HTTP archive", func(c *config.SyncConfig) { c.Archive.URL = "http://10.0.0.10:8092" }, nil, nil, "database startup check"},
		{"unsupported archive protocol", func(c *config.SyncConfig) { c.Archive.URL = "ftp://localhost" }, nil, nil, "HTTP or HTTPS"},
		{"workers", func(c *config.SyncConfig) { c.Collection.Workers = 65 }, nil, nil, "worker counts"},
		{"metadata workers", func(c *config.SyncConfig) { c.Collection.MetadataWorkers = 0 }, nil, nil, "worker counts"},
		{"asset workers", func(c *config.SyncConfig) { c.Collection.AssetWorkers = 65 }, nil, nil, "worker counts"},
		{"negative budget", func(c *config.SyncConfig) { c.Collection.ProjectTimeBudget = -time.Second }, nil, nil, "time_budget"},
		{"zero rate", func(c *config.SyncConfig) { c.Collection.RequestsPerSecond = 0 }, nil, nil, "finite and positive"},
		{"infinite rate", func(c *config.SyncConfig) { c.Collection.RequestsPerSecond = math.Inf(1) }, nil, nil, "finite and positive"},
		{"project limit", func(c *config.SyncConfig) { c.Collection.MaxProjectsPerRun = 0 }, nil, nil, "max_projects_per_run"},
		{"extra argument", nil, []string{"extra"}, nil, "unexpected command arguments"},
		{"unknown option", nil, []string{"-unknown"}, nil, "flag provided but not defined"},
		{"missing archive token", nil, nil, func(t *testing.T, c config.SyncConfig) { t.Setenv(c.Archive.PublisherTokenEnv, "") }, "distinct archive publisher"},
		{"archive token equals scheduler", nil, nil, func(t *testing.T, c config.SyncConfig) { t.Setenv(c.Archive.PublisherTokenEnv, scheduleToken) }, "distinct archive publisher"},
		{"non-local fixture", func(c *config.SyncConfig) { c.Scratch.FixtureURL = "https://scratch.example" }, nil, nil, "loopback HTTPS"},
		{"plain HTTP fixture", func(c *config.SyncConfig) { c.Scratch.FixtureURL = "http://127.0.0.1" }, nil, nil, "loopback HTTPS"},
		{"fixture with credentials", func(c *config.SyncConfig) { c.Scratch.FixtureURL = "https://user@localhost" }, nil, nil, "loopback HTTPS"},
		{"local fixture reaches database", func(c *config.SyncConfig) { c.Scratch.FixtureURL = "https://[::1]:8443/" }, nil, nil, "database startup check"},
		{"live upstream reaches database", nil, nil, nil, "database startup check"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.DefaultSync()
			cfg.Database.Host = "127.0.0.1"
			cfg.Database.Port = 1
			cfg.Database.ConnectTimeout = 100 * time.Millisecond
			if tc.change != nil {
				tc.change(&cfg)
			}
			path := writeSyncConfig(t, cfg)
			setEnvironment(t, cfg)
			t.Setenv(cfg.Database.PasswordEnv, "test-password")
			if tc.env != nil {
				tc.env(t, cfg)
			}
			args := append([]string{"-config", path}, tc.args...)
			err := run(t.Context(), args, net.Listen)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %s", err, tc.want)
			}
		})
	}
}

func TestStartAndStop(t *testing.T) {
	db := testpostgres.NewThrough(t, "../../migrations", "019_archive_events_cursor.sql")
	cfg := config.DefaultSync()
	cfg.Database = testpostgres.DatabaseConfig(t, db)
	cfg.Database.MaxOpenConns = 20
	cfg.Archive.URL = "http://10.0.0.10:8092"
	cfg.Scratch.FixtureURL = "https://localhost"
	cfg.Server.Listen = "127.0.0.1:0"
	setEnvironment(t, cfg)
	path := writeSyncConfig(t, cfg)
	if _, err := db.Exec("ALTER TABLE sync.collection_run_results DROP COLUMN stage_stats, DROP COLUMN retry_since, DROP COLUMN retry_after, DROP COLUMN phase_updated_at, DROP COLUMN last_failure_reason; ALTER TABLE sync.collection_runs DROP COLUMN worker_count_previous; DROP FUNCTION sync.merge_stage_stats(jsonb,jsonb)"); err != nil {
		t.Fatal(err)
	}
	for _, migration := range []string{"010_task_retry_after", "011_task_phase_updated_at", "012_task_failure_reason",
		"013_worker_count_previous", "014_stage_stats", "020_schedule_submissions"} {
		t.Run("missing "+migration, func(t *testing.T) {
			listen := func(string, string) (net.Listener, error) {
				t.Fatal("listening before all task migrations were applied")
				return nil, nil
			}
			err := run(t.Context(), []string{"-config", path}, listen)
			if err == nil || !strings.Contains(err.Error(), "Sync database schema") {
				t.Fatalf("incomplete database: %v", err)
			}
		})
		raw, err := os.ReadFile("../../migrations/" + migration + ".sql")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(string(raw)); err != nil {
			t.Fatal(err)
		}
	}
	for _, migration := range []string{"021_request_gate_wait", "022_drop_request_gate_wait", "023_drop_crawl_state", "024_users_comments"} {
		if migration == "024_users_comments" {
			err := run(t.Context(), []string{"-config", path}, func(string, string) (net.Listener, error) {
				t.Fatal("listening before the related collection report migration was applied")
				return nil, nil
			})
			if err == nil || !strings.Contains(err.Error(), "Sync database schema") {
				t.Fatalf("incomplete database: %v", err)
			}
		}
		raw, err := os.ReadFile("../../migrations/" + migration + ".sql")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(string(raw)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	address := make(chan string, 1)
	listen := func(network, addr string) (net.Listener, error) {
		l, err := net.Listen(network, addr)
		if err == nil {
			address <- l.Addr().String()
		}
		return l, err
	}
	stopped := make(chan struct{})
	var runErr error
	go func() {
		defer close(stopped)
		runErr = run(ctx, []string{"-config", path}, listen)
	}()
	defer func() {
		stop()
		select {
		case <-stopped:
			if runErr != nil {
				t.Errorf("service stopped: %v", runErr)
			}
		case <-time.After(10 * time.Second):
			t.Error("service did not stop after cancellation")
		}
	}()
	var endpoint string
	select {
	case endpoint = <-address:
	case <-stopped:
		t.Fatalf("service stopped before listening: %v", runErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+endpoint+api.RunsPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+scheduleToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("list runs after startup: %s", resp.Status)
	}
}
