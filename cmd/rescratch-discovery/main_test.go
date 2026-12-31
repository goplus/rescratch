package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/goplus/rescratch/config"
	d "github.com/goplus/rescratch/internal/discovery"
	schedulerhttp "github.com/goplus/rescratch/internal/scheduler/http"
	schedulerpg "github.com/goplus/rescratch/internal/scheduler/postgres"
	"github.com/goplus/rescratch/internal/scheduler/siteconfig"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestDiscoveryCLIRequiresConfig(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), nil, &out); err == nil {
		t.Fatal("accepted missing config")
	}
}

func TestDiscoveryDoesNotInitializeCore(t *testing.T) {
	t.Setenv("RESCRATCH_SCHEDULER_SITE_TOKEN", "private-site-test-token")
	unavailable := httptest.NewServer(http.NotFoundHandler())
	defer unavailable.Close()
	db := testpostgres.New(t, "../../migrations")
	cfg := testpostgres.DatabaseConfig(t, db)
	path := filepath.Join(t.TempDir(), "discovery.yaml")
	content := fmt.Sprintf("scheduler: {url: %s}\ndatabase:\n  host: %s\n  port: %d\n  name: %s\n  user: %s\n  password_env: %s\n  ssl_mode: %s\ndiscovery: {enabled: true, start_id: 1, end_id: 3, batch_size: 2, track_task_types: [scratch.project.metadata.v1]}\n", unavailable.URL, cfg.Host, cfg.Port, cfg.Name, cfg.User, cfg.PasswordEnv, cfg.SSLMode)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"-config", path, "-once"}, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "scheduler is not configured") {
		t.Fatalf("unconfigured: %v", err)
	}
	var n int
	if err := db.QueryRow("SELECT count(*) FROM scheduler.scheduling_groups").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}

func TestDiscoverySixGroupSubmission(t *testing.T) {
	t.Setenv("RESCRATCH_EXECUTOR_READ_TOKEN", "executor-test-token")
	t.Setenv("RESCRATCH_READ_TOKEN", "archive-test-token")
	db := testpostgres.New(t, "../../migrations")
	cfg := testpostgres.DatabaseConfig(t, db)
	cfg.User = fmt.Sprintf("discovery_%d", time.Now().UnixNano())
	t.Setenv(cfg.PasswordEnv, "restricted-discovery-test")
	if _, err := db.Exec("CREATE ROLE " + cfg.User + " LOGIN PASSWORD 'restricted-discovery-test'"); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP ROLE " + cfg.User)
	defer db.Exec("DROP OWNED BY " + cfg.User)
	grants, err := os.ReadFile("../../config/discovery-grants.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(strings.ReplaceAll(string(grants), "rescratch_discovery", cfg.User)); err != nil {
		t.Fatal(err)
	}
	scheduler, err := config.LoadScheduler("../../config/scheduler.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err = schedulerpg.ApplySiteConfig(t.Context(), db, siteconfig.FromConfig(scheduler)); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("UPDATE scheduler.scheduling_groups SET weight=77,max_concurrency=3 WHERE id='scratch-discovery'"); err != nil {
		t.Fatal(err)
	}
	const token = "private-site-test-token"
	t.Setenv("RESCRATCH_SCHEDULER_SITE_TOKEN", token)
	site, err := schedulerpg.OpenSite(t.Context(), db, "scratch", "scratch-discovery")
	if err != nil {
		t.Fatal(err)
	}
	h, err := schedulerhttp.NewHandler(site, token)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	example, err := os.ReadFile("../../config/rescratch-discovery.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	_, scan, ok := bytes.Cut(example, []byte("discovery:"))
	if !ok {
		t.Fatal("missing discovery example")
	}
	scan = bytes.ReplaceAll(scan, []byte("    # - scratch."), []byte("    - scratch."))
	path := filepath.Join(t.TempDir(), "discovery.yaml")
	content := fmt.Sprintf(`scheduler: {url: %s}
executor:
  url: http://127.0.0.1:8091
  token_env: RESCRATCH_EXECUTOR_READ_TOKEN
archive:
  url: http://127.0.0.1:8092
  token_env: RESCRATCH_READ_TOKEN
database:
  host: %s
  port: %d
  name: %s
  user: %s
  password_env: %s
  ssl_mode: %s
discovery:%s`, srv.URL, cfg.Host, cfg.Port, cfg.Name, cfg.User, cfg.PasswordEnv, cfg.SSLMode, scan)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"-config", path, "-once"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM discovery.submissions s JOIN scheduler.tasks t ON t.id::text=s.task_id WHERE t.status='queued' AND t.group_id='scratch-discovery'").Scan(&count); err != nil || count != 1 {
		t.Fatalf("queued submissions=%d err=%v", count, err)
	}

	// 仅准备到期状态，任务登记和受理走真实的 Scheduler Core。
	if _, err = db.Exec(`INSERT INTO discovery.targets(project_id,task_type,item_key,status,next_check_at)
 VALUES(2001,'scratch.project.metadata.v1','','ungraded',now());
 INSERT INTO discovery.targets(project_id,task_type,item_key,status,next_check_at,checkpoint) VALUES
 (2001,'scratch.project.archive.v1','check','active',now(),'{"Observation":"example"}'),
 (2001,'scratch.comments.page.v1','roots','active',now(),NULL),
 (2001,'scratch.asset.collect.v2',repeat('a',64)||':00000000000000000000000000000000.png','active',now(),jsonb_build_object('Asset','00000000000000000000000000000000.png','Version',repeat('a',64),'Reason','lost','Round',1));
 INSERT INTO discovery.pending_ids(origin_key,last_failure_key,reason,members,inaccessible_since,last_inaccessible_at,next_check_at)
 SELECT work_key,work_key,'inaccessible','{[2000,2001)}',now()-interval '8 days',now()-interval '8 days',now()-interval '1 day'
 FROM discovery.submissions`); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"-config", path, "-once"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	for _, group := range []d.Group{d.GroupRefresh, d.GroupRescan, d.GroupArchive, d.GroupComments, d.GroupRepair} {
		task, _ := group.TaskType()
		if err := db.QueryRow(`SELECT count(*) FROM discovery.submissions s JOIN scheduler.tasks t ON t.id::text=s.task_id
 WHERE t.status='queued' AND t.group_id=$1 AND t.task_type=$2 AND s.spec->>'group'=t.group_id`, group, task).Scan(&count); err != nil || count != 1 {
			t.Fatalf("%s queued=%d err=%v", group, count, err)
		}
	}
	var weight, limit int
	if err := db.QueryRow("SELECT weight,max_concurrency FROM scheduler.scheduling_groups WHERE id='scratch-discovery'").Scan(&weight, &limit); err != nil || weight != 77 || limit != 3 {
		t.Fatal(weight, limit, err)
	}
	var upload int64
	if err := db.QueryRow("SELECT (estimated_usage->>'upload_bytes')::bigint FROM scheduler.tasks WHERE group_id='scratch-discovery' LIMIT 1").Scan(&upload); err != nil || upload != 2000*3277 {
		t.Fatal(upload, err)
	}
}

func TestBearerTransportPreservesOriginalRequest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Values("Authorization"); len(got) != 1 || got[0] != "Bearer archive-token" {
			t.Errorf("archive authorization = %v", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer original")
	client := &http.Client{Transport: bearerTransport{token: "archive-token", host: req.URL.Host}}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if got := req.Header.Get("Authorization"); got != "Bearer original" {
		t.Fatalf("original authorization changed to %q", got)
	}
}

func TestBearerTransportRejectsOtherHost(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Fatal("unexpected request")
	}))
	defer server.Close()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: bearerTransport{token: "archive-token", host: "archive.example:443"}}
	if _, err := client.Do(req); err == nil || !strings.Contains(err.Error(), "target mismatch") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestCheckpointCLI(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	cfg := testpostgres.DatabaseConfig(t, db)
	if os.Getenv(cfg.PasswordEnv) == "" {
		t.Setenv(cfg.PasswordEnv, "local-test-password")
	}
	t.Setenv("RESCRATCH_SCHEDULER_SITE_TOKEN", "test-site-token-123456")
	t.Setenv("RESCRATCH_READ_TOKEN", "")
	t.Setenv("RESCRATCH_EXECUTOR_READ_TOKEN", "")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/v1/scheduler/results:pull":
			fmt.Fprint(w, `{"items":[]}`)
		case "/internal/v1/scheduler/tasks:batchSubmit":
			fmt.Fprint(w, `{"group":"scratch-discovery","accepted_count":1,"remaining_capacity":0,"retry_after_ms":1000,"items":[{"work_key":"scratch/scan/1/1/101","status":"accepted","task_id":"t101"},{"work_key":"scratch/scan/1/1/100","status":"rejected","code":"QUEUE_FULL","retryable":true}]}`)
		default:
			t.Errorf("unexpected endpoint %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	yaml := fmt.Sprintf(`scheduler: {url: %s}
database:
  host: %s
  port: %d
  name: %s
  user: %s
  password_env: %s
  ssl_mode: %s
discovery: {enabled: true, start_id: 100, end_id: 101, batch_size: 2}
`, srv.URL, cfg.Host, cfg.Port, cfg.Name, cfg.User, cfg.PasswordEnv, cfg.SSLMode)
	path := filepath.Join(t.TempDir(), "checkpoints.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run(t.Context(), []string{"-config", path, "-checkpoints", "-once"}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "submitted=true") {
		t.Fatal(out.String())
	}
	var next int
	if err := db.QueryRow("SELECT next_id FROM discovery.scan_ranges WHERE pending_window IS NOT NULL").Scan(&next); err != nil || next != 100 {
		t.Fatal(next, err)
	}
}
