package collection

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestRecoverOrphansResetsStaleAndFailsExhausted(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	run := uuid.New()
	if _, err := db.Exec(`INSERT INTO sync.collection_runs(run_id,config_path,status,started_at,configured_project_count,requested_rps,worker_count)
 VALUES($1,'test','running',now(),4,1,1)`, run); err != nil {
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

	worker := newTestWorker(db, Scratch{}, nil, nil)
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
	if status, _, finished := read(1); status != "pending" || finished {
		t.Fatalf("stale retryable task: status=%s finished=%v", status, finished)
	}
	if status, _, finished := read(2); status != "failed" || !finished {
		t.Fatalf("exhausted task: status=%s finished=%v", status, finished)
	}
	if status, phase, _ := read(3); status != "collecting" || phase != "uploading" {
		t.Fatalf("in-flight task changed: status=%s phase=%s", status, phase)
	}
	if status, _, _ := read(4); status != "pending" {
		t.Fatalf("pending task changed: status=%s", status)
	}
	var code string
	if err := db.QueryRow(`SELECT coalesce(error_code,'') FROM sync.collection_run_results WHERE run_id=$1 AND project_id=2`, run).Scan(&code); err != nil {
		t.Fatal(err)
	}
	if code != "NO_PROGRESS" {
		t.Fatalf("exhausted task code=%s", code)
	}
}
