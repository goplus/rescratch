package main

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
	schedulerpg "github.com/goplus/rescratch/internal/scheduler/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestPublishCoreConfiguration(t *testing.T) {
	ctx := t.Context()
	const path = "../../config/scheduler.example.yaml"
	db := testpostgres.NewThrough(t, "../../migrations", "037_discovery_follow.sql")
	cfg, err := config.LoadScheduler(path)
	if err != nil {
		t.Fatal(err)
	}
	old := cfg
	old.SchedulingGroups = append([]config.SchedulingGroup(nil), cfg.SchedulingGroups[:3]...)
	old.SchedulingGroups[0].Weight = 8
	if err = schedulerpg.Bootstrap(ctx, db, old); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("UPDATE scheduler.scheduling_groups SET fairness_reserved_usage=42"); err != nil {
		t.Fatal(err)
	}
	migration, err := os.ReadFile("../../migrations/039_scheduler_task_types.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(string(migration)); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal("invalid test database URL")
	}
	var name string
	if err = db.QueryRow("SELECT current_database()").Scan(&name); err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	q := u.Query()
	q.Del("dbname")
	u.RawQuery = q.Encode()
	t.Setenv("DATABASE_URL", u.String())
	for range 2 {
		if err = run(ctx, []string{"-config", path}); err != nil {
			t.Fatal(err)
		}
	}
	for id, want := range map[string][2]int{"scratch-discovery": {40, 8}, "scratch-refresh": {20, 4}, "scratch-rescan": {5, 2}, "scratch-archive": {25, 4}, "scratch-comments": {5, 2}, "scratch-repair": {5, 2}} {
		var got [2]int
		if err = db.QueryRow("SELECT weight,max_concurrency FROM scheduler.scheduling_groups WHERE id=$1", id).Scan(&got[0], &got[1]); err != nil || got != want {
			t.Fatal(id, got, err)
		}
	}
	var reserved int
	if err = db.QueryRow("SELECT sum(fairness_reserved_usage) FROM scheduler.scheduling_groups").Scan(&reserved); err != nil || reserved != 126 {
		t.Fatal(reserved, err)
	}
	if _, err = db.Exec("UPDATE scheduler.scheduling_groups SET task_type=NULL WHERE id='scratch-comments'"); err != nil {
		t.Fatal(err)
	}
	if _, err = schedulerpg.OpenSite(ctx, db, "scratch", "scratch-discovery"); err == nil || !strings.Contains(err.Error(), "scratch-comments") {
		t.Fatalf("accepted incomplete scheduler configuration: %v", err)
	}
	if _, err = db.Exec("UPDATE scheduler.scheduling_groups SET task_type='scratch.comments.page.v1' WHERE id='scratch-comments'"); err != nil {
		t.Fatal(err)
	}
	role := fmt.Sprintf("rescratch_discovery_%d", time.Now().UnixNano())
	password := "discovery-test-password"
	if _, err = db.Exec(fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s'", role, password)); err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP ROLE " + role)
	grants, err := os.ReadFile("../../config/discovery-grants.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(strings.ReplaceAll(string(grants), "rescratch_discovery", role)); err != nil {
		t.Fatal(err)
	}
	restrictedURL := *u
	restrictedURL.User = url.UserPassword(role, password)
	restricted, err := sql.Open("postgres", restrictedURL.String())
	if err != nil {
		t.Fatal(err)
	}
	defer restricted.Close()
	if err = restricted.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err = schedulerpg.OpenSite(ctx, restricted, "scratch", "scratch-discovery"); err != nil {
		t.Fatalf("restricted Discovery role cannot start: %v", err)
	}
	site, err := schedulerpg.OpenSite(ctx, db, "scratch", "scratch-discovery")
	if err != nil {
		t.Fatal(err)
	}
	const kind = "scratch.project.metadata.v1"
	before, err := site.GetUsageDefaults(ctx, kind)
	if err != nil || before.BaseObjects != 1 || before.Usage[api.WorkerMS] != 240 || before.Version != "scheduler:"+kind+":1" {
		t.Fatal(before, err)
	}
	cfg.TaskTypes[kind].DefaultUsage[api.WorkerMS] = 321
	if err = schedulerpg.ApplySiteConfig(ctx, db, cfg); err != nil {
		t.Fatal(err)
	}
	after, err := site.GetUsageDefaults(ctx, kind)
	if err != nil || after.Version == before.Version || after.Usage[api.WorkerMS] != 321 {
		t.Fatal(after, err)
	}
	spec := api.TaskSpec{Submitter: "scratch", TaskType: kind, Group: "scratch-comments", WorkKey: "conflict", EligibleAt: time.Now(), Payload: []byte(`{"id":1}`), ExpectedValue: 1}
	for group, code := range map[string]string{"scratch-comments": "INVALID_TASK", "missing": "UNKNOWN_GROUP"} {
		spec.Group = group
		_, err = site.SubmitTask(ctx, spec)
		var rejection *api.PermanentRejectError
		if !errors.As(err, &rejection) || rejection.Code != code {
			t.Fatal(group, err)
		}
	}
	var count int
	if err = db.QueryRow("SELECT count(*) FROM scheduler.tasks").Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}
