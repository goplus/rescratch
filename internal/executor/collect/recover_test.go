package collect

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestRecoverIssue60ReopensOnlyOriginalFailures(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	run := uuid.MustParse("4a64c8a7-ba80-4eb7-a7da-f4af7202216e")
	if _, err := db.Exec(`INSERT INTO sync.collection_runs(run_id,config_path,status,started_at,finished_at,configured_project_count,requested_rps,worker_count)
 VALUES($1,'test','succeeded',now(),now(),3,1,1)`, run); err != nil {
		t.Fatal(err)
	}
	// One original result, one newer failure for a listed project, and the 71st project.
	if _, err := db.Exec(`INSERT INTO sync.collection_run_results(run_id,project_id,status,error_code,attempt_count,finished_at,publication_id,receipt_json)
 SELECT $1,id,'failed','ARCHIVE_UNAVAILABLE',3,finished,'old',jsonb_build_object('projectId',id,'publicationId','old','collectionStatus','failed')
 FROM (VALUES (711926918, '2026-12-06 12:06:47+00'::timestamptz),
              (681013188, now()), (1394666021, '2026-12-06 12:25:09+00')) AS tasks(id,finished)`, run); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../../../config/recover-issue60.sql")
	if err != nil {
		t.Fatal(err)
	}
	recoverRun := strings.ReplaceAll(string(raw), ":'run_id'", "'"+run.String()+"'")
	if _, err := db.Exec(recoverRun); err != nil {
		t.Fatal(err)
	}
	pg := Postgres{DB: db}
	tasks, err := pg.Claim(t.Context(), run, 3)
	if err != nil || len(tasks) != 1 || tasks[0].ProjectID != 711926918 {
		t.Fatalf("reclaimed tasks=%v err=%v", tasks, err)
	}
	var reset bool
	if err := db.QueryRow(`SELECT attempt_count=1 AND receipt_json IS NULL AND publication_id IS NULL AND finished_at IS NULL
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, run, tasks[0].ProjectID).Scan(&reset); err != nil || !reset {
		t.Fatalf("old terminal fields still present: reset=%t err=%v", reset, err)
	}
	if err := pg.failTask(t.Context(), run, tasks[0].ProjectID, "ARCHIVE_UNAVAILABLE"); err != nil {
		t.Fatal(err)
	}
	if done, err := pg.Finish(t.Context(), run); err != nil || !done {
		t.Fatalf("finish=%t err=%v", done, err)
	}
	if _, err = db.Exec(recoverRun); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := db.QueryRow("SELECT status FROM sync.collection_runs WHERE run_id=$1", run).Scan(&status); err != nil || status != "succeeded" {
		t.Fatalf("repeated recovery reopened run: status=%q err=%v", status, err)
	}
}

func TestRecoverOrphansResetsStaleAndFailsExhausted(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	run := uuid.New()
	if _, err := db.Exec(`INSERT INTO sync.collection_runs(run_id,config_path,status,started_at,configured_project_count,requested_rps,worker_count)
 VALUES($1,'test','running',now(),6,1,1)`, run); err != nil {
		t.Fatal(err)
	}
	seed := func(project int64, status string, attempts int, started time.Time) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO sync.collection_run_results(run_id,project_id,status,phase,attempt_count,started_at)
 VALUES($1,$2,$3,'uploading',$4,$5)`, run, project, status, attempts, started); err != nil {
			t.Fatal(err)
		}
	}
	stale := time.Now().Add(-time.Hour)
	seed(1, "collecting", 1, stale)
	seed(2, "collecting", maxNoProgressAttempts, stale)
	seed(3, "collecting", 1, time.Now())
	seed(4, "pending", 1, stale)
	seed(5, "collecting", maxNoProgressAttempts, stale)
	seed(6, "collecting", maxNoProgressAttempts, stale)
	if _, err := db.Exec(`INSERT INTO sync.request_attempts(run_id,project_id,endpoint_kind,target_identifier,requested_at,duration_ms,succeeded)
 VALUES($1,5,'project_file','5',now()-interval '10 minutes 50 seconds',30000,true)`, run); err != nil {
		t.Fatal(err)
	}

	worker := newTestWorker(db, scratch.Config{}, nil, nil)
	if err := worker.SetPhase(t.Context(), run, 6, "downloading"); err != nil {
		t.Fatal(err)
	}
	if err := worker.recoverOrphans(t.Context(), run); err != nil {
		t.Fatal(err)
	}

	read := func(project int64) (string, string, bool) {
		t.Helper()
		var status, phase string
		var finished bool
		err := db.QueryRow(`SELECT status,coalesce(phase,''),finished_at IS NOT NULL
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, run, project).Scan(&status, &phase, &finished)
		if err != nil {
			t.Fatal(err)
		}
		return status, phase, finished
	}
	if status, phase, finished := read(1); status != "pending" || phase != "" || finished {
		t.Fatalf("stale retryable task: status=%s finished=%v", status, finished)
	}
	if status, phase, finished := read(2); status != "failed" || phase != "uploading" || !finished {
		t.Fatalf("exhausted task: status=%s finished=%v", status, finished)
	}
	if status, phase, _ := read(3); status != "collecting" || phase != "uploading" {
		t.Fatalf("in-flight task changed: status=%s phase=%s", status, phase)
	}
	if status, _, _ := read(4); status != "pending" {
		t.Fatalf("pending task changed: status=%s", status)
	}
	for _, project := range []int64{5, 6} {
		if status, _, finished := read(project); status != "collecting" || finished {
			t.Fatalf("project %d with recent progress: status=%s finished=%v", project, status, finished)
		}
	}
	var code string
	if err := db.QueryRow(`SELECT coalesce(error_code,'') FROM sync.collection_run_results WHERE run_id=$1 AND project_id=2`, run).Scan(&code); err != nil {
		t.Fatal(err)
	}
	if code != "NO_PROGRESS" {
		t.Fatalf("exhausted task code=%s", code)
	}
}
