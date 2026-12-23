package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/goplus/rescratch/config"
	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestDiscoveryCLIRequiresConfig(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), nil, &out); err == nil {
		t.Fatal("accepted missing config")
	}
}

func TestDiscoveryCLIRequiresSchedulerConfig(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	cfg := testpostgres.DatabaseConfig(t, db)
	path := filepath.Join(t.TempDir(), "discovery.yaml")
	content := fmt.Sprintf("database:\n  host: %s\n  port: %d\n  name: %s\n  user: %s\n  password_env: %s\n  ssl_mode: %s\ndiscovery: {enabled: true, start_id: 1, end_id: 3, batch_size: 2, track_task_types: [scratch.project.metadata.v1]}\n", cfg.Host, cfg.Port, cfg.Name, cfg.User, cfg.PasswordEnv, cfg.SSLMode)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"-config", path, "-once"}, &bytes.Buffer{}); err == nil {
		t.Fatal("accepted missing scheduler config")
	}
}

func TestDiscoverySchedulerExample(t *testing.T) {
	c, err := config.LoadScheduler("../../config/scheduler.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for i, g := range c.SchedulingGroups {
		incomplete := c
		incomplete.SchedulingGroups = slices.Delete(slices.Clone(c.SchedulingGroups), i, i+1)
		if _, _, err := buildPolicy(incomplete, []string{string(d.TaskArchive), string(d.TaskComments)}); err == nil || err.Error() != "missing scheduler group "+g.ID {
			t.Fatalf("missing %s: %v", g.ID, err)
		}
	}
	p, v, err := buildPolicy(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	kind := string(d.TaskMetadata)
	if got, want := p.Types[kind].ResourcePoolIDs, c.TaskTypes[kind].ResourcePoolIDs; !slices.Equal(got, want) {
		t.Errorf("pool bindings %v, want %v", got, want)
	}
	est, err := d.EstimateScan(d.ScanInput{Objects: 1000, AsOf: time.Now(), Mode: d.ExecutionFetch, ColdStart: .2}, v.Values[d.TaskMetadata])
	if err != nil || est.Usage.UploadBytes == nil || *est.Usage.UploadBytes != 3277000 {
		t.Errorf("cold start upload %v: %v", est.Usage.UploadBytes, err)
	}
	c.TaskTypes["scratch.project.archive.v1"] = config.TaskType{DefaultUsage: map[string]int64{"worker_ms": 999}}
	for i := 0; i < 32; i++ {
		_, defaults, err := buildPolicy(c, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, mode := range []d.ExecutionMode{d.ExecutionFetch, d.ExecutionSave} {
			x, err := defaults.Defaults(t.Context(), d.TaskMetadata, mode)
			if err != nil {
				t.Fatal(err)
			}
			if x.TaskType != d.TaskMetadata || x.Usage.WorkerMS == nil || *x.Usage.WorkerMS != 240 {
				t.Fatalf("%s defaults from %s", mode, x.TaskType)
			}
		}
	}
}

func TestDiscoverySixGroupSubmission(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	cfg := testpostgres.DatabaseConfig(t, db)
	scheduler, err := filepath.Abs("../../config/scheduler.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	example, err := os.ReadFile("../../config/rescratch-discovery.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	_, scan, ok := bytes.Cut(example, []byte("discovery:"))
	if !ok {
		t.Fatal("missing discovery example")
	}
	scan = bytes.Replace(scan, []byte("  cold_start:"), []byte("    - scratch.project.archive.v1\n    - scratch.comments.page.v1\n  cold_start:"), 1)
	path := filepath.Join(t.TempDir(), "discovery.yaml")
	content := fmt.Sprintf(`database:
  host: %s
  port: %d
  name: %s
  user: %s
  password_env: %s
  ssl_mode: %s
scheduler:
  config_path: '%s'
discovery:%s`, cfg.Host, cfg.Port, cfg.Name, cfg.User, cfg.PasswordEnv, cfg.SSLMode, scheduler, scan)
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
 (2001,'scratch.asset.repair.v1',repeat('a',64)||':00000000000000000000000000000000.png','active',now(),jsonb_build_object('Asset','00000000000000000000000000000000.png','Version',repeat('a',64),'Reason','lost','Round',1));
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
}
