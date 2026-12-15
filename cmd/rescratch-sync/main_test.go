package main

import (
	"context"
	"flag"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/sync"
	"github.com/goplus/rescratch/internal/testpostgres"
)

const scheduleToken = "scheduler-test-token"

func setEnvironment(t *testing.T, dsn string) {
	t.Helper()
	t.Setenv("RESCRATCH_SYNC_DATABASE_URL", dsn)
	t.Setenv("RESCRATCH_STORAGE_TOKEN", "storage-test-token")
	t.Setenv("RESCRATCH_SCHEDULE_TOKEN", scheduleToken)
	t.Setenv("RESCRATCH_SYNC_READ_TOKEN", "reporting-test-token")
}

func TestStartupValidation(t *testing.T) {
	const schemaError = "Sync database schema or permissions unavailable"
	for _, tc := range []struct {
		name             string
		args             []string
		key, value, want string
	}{
		{"public bind", []string{"-listen", "0.0.0.0:8091"}, "", "", "loopback"},
		{"plain HTTP Git", []string{"-git-url", "http://localhost:8080"}, "", "", schemaError},
		{"private HTTP Git", []string{"-git-url", "http://10.0.0.10:8092"}, "", "", schemaError},
		{"unsupported Git protocol", []string{"-git-url", "ftp://localhost"}, "", "", "HTTP or HTTPS"},
		{"workers", []string{"-workers", "65"}, "", "", "worker count"},
		{"metadata workers", []string{"-metadata-workers", "0"}, "", "", "metadata or asset worker count"},
		{"asset workers", []string{"-asset-workers", "65"}, "", "", "metadata or asset worker count"},
		{"negative budget", []string{"-project-time-budget", "-1s"}, "", "", "project time budget"},
		{"zero rate", []string{"-rps", "0"}, "", "", "request rate"},
		{"infinite rate", []string{"-rps", "+Inf"}, "", "", "request rate"},
		{"NaN rate", []string{"-rps", "NaN"}, "", "", "request rate"},
		{"project limit", []string{"-max-projects", "0"}, "", "", "invalid Sync settings"},
		{"extra argument", []string{"extra"}, "", "", "unexpected command arguments"},
		{"unknown option", []string{"-unknown"}, "", "", "flag provided but not defined"},
		{"missing Git token", nil, "RESCRATCH_STORAGE_TOKEN", "", "distinct Git Server"},
		{"Git token equals scheduler", nil, "RESCRATCH_STORAGE_TOKEN", scheduleToken, "distinct Git Server"},
		{"reader equals scheduler", nil, "RESCRATCH_SYNC_READ_TOKEN", scheduleToken, "invalid Sync settings"},
		{"missing database", nil, "RESCRATCH_SYNC_DATABASE_URL", "", "DATABASE_URL is required"},
		{"non-local fixture", []string{"-scratch-fixture-url", "https://scratch.example"}, "", "", "loopback HTTPS"},
		{"plain HTTP fixture", []string{"-scratch-fixture-url", "http://127.0.0.1"}, "", "", "loopback HTTPS"},
		{"fixture with credentials", []string{"-scratch-fixture-url", "https://user@localhost"}, "", "", "loopback HTTPS"},
		{"local fixture", []string{"-scratch-fixture-url", "https://[::1]:8443/"}, "", "", schemaError},
		{"live upstream", nil, "", "", schemaError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setEnvironment(t, "postgres://localhost/test")
			if tc.key != "" {
				t.Setenv(tc.key, tc.value)
			}
			// All checks are local. Valid options reach the database readiness check.
			ctx, stop := context.WithCancel(t.Context())
			stop()
			args := append([]string{"-git-url", "https://git.example"}, tc.args...)
			err := run(ctx, flag.NewFlagSet("sync", flag.ContinueOnError), args, net.Listen)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %s", err, tc.want)
			}
		})
	}
}

func TestStartAndStop(t *testing.T) {
	db := testpostgres.NewThrough(t, "../../migrations", "019_archive_events_cursor.sql")
	dsn, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal("invalid test database URL")
	}
	var name string
	if err := db.QueryRow("SELECT current_database()").Scan(&name); err != nil {
		t.Fatal(err)
	}
	dsn.Path = "/" + name
	query := dsn.Query()
	query.Del("dbname")
	dsn.RawQuery = query.Encode()
	setEnvironment(t, dsn.String())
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
			err := run(t.Context(), flag.NewFlagSet("sync", flag.ContinueOnError), []string{"-git-url", "https://localhost"}, listen)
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
	for _, migration := range []string{"021_request_gate_wait", "022_drop_request_gate_wait", "023_drop_crawl_state"} {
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
		flags := flag.NewFlagSet("sync", flag.ContinueOnError)
		runErr = run(ctx, flags, []string{"-git-url", "http://10.0.0.10:8092", "-scratch-fixture-url", "https://localhost", "-listen", "127.0.0.1:0"}, listen)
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
