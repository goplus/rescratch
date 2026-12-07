package collection

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/goplus/rescratch/model"
)

// 只有连接断开、超时和 5xx 属于上游临时故障；明确的客户端结论不重试。
func TestTransientFailureClassification(t *testing.T) {
	for _, tc := range []struct {
		code      string
		transient bool
	}{
		{"", false},
		{"UPSTREAM_NETWORK_ERROR", true},
		{"UPSTREAM_HTTP_500", true},
		{"UPSTREAM_HTTP_503", true},
		{"UPSTREAM_HTTP_404", false},
		{"UPSTREAM_HTTP_403", false},
		{"UPSTREAM_RESPONSE_TOO_LARGE", false},
		{"INVALID_METADATA", false},
		{"EMPTY_PROJECT_FILE", false},
		{"ASSET_HASH_MISMATCH", false},
	} {
		failure := upstreamResponse{code: tc.code}.transientFailure()
		if (failure != nil) != tc.transient {
			t.Fatalf("code %q: classified transient = %t", tc.code, failure != nil)
		}
		if failure != nil && failure.Code != tc.code {
			t.Fatalf("code %q: carried %q", tc.code, failure.Code)
		}
	}
}

// 上游临时故障在预算内退回 pending，用尽后保留上游码作为终态原因。
func TestSettleUpstreamTransientFailureRetriesTask(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	run := uuid.New()
	if _, err := db.Exec(`INSERT INTO sync.collection_runs(run_id,config_path,status,started_at,configured_project_count,requested_rps,worker_count)
 VALUES($1,'test','running',now(),1,1,1)`, run); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sync.collection_run_results(run_id,project_id,status,attempt_count)
 VALUES($1,7,'collecting',1)`, run); err != nil {
		t.Fatal(err)
	}
	pg := Postgres{DB: db, RetryBackoff: 5 * time.Second}
	if err := pg.settleTaskFailure(t.Context(), run, 7, &upstreamFailure{Code: "UPSTREAM_HTTP_503"}); err != nil {
		t.Fatal(err)
	}
	var status, retrySet string
	var code, reason *string
	if err := db.QueryRow(`SELECT status,
 coalesce((retry_after > now())::text,'false'),error_code,last_failure_reason
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=7`, run).
		Scan(&status, &retrySet, &code, &reason); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || retrySet != "true" || code != nil || reason != nil {
		t.Fatalf("retryable upstream failure: status=%s retry_after_set=%s code=%v reason=%v", status, retrySet, code, reason)
	}

	// 第三次领取仍失败：结算为 failed，原因码保留上游码，短码写入 last_failure_reason。
	if _, err := db.Exec(`UPDATE sync.collection_run_results
 SET status='collecting',attempt_count=3,retry_after=NULL WHERE run_id=$1 AND project_id=7`, run); err != nil {
		t.Fatal(err)
	}
	if err := pg.settleTaskFailure(t.Context(), run, 7, &upstreamFailure{Code: "UPSTREAM_NETWORK_ERROR"}); err != nil {
		t.Fatal(err)
	}
	var finished bool
	if err := db.QueryRow(`SELECT status,coalesce(error_code,''),coalesce(last_failure_reason,''),finished_at IS NOT NULL
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=7`, run).
		Scan(&status, &code, &reason, &finished); err != nil {
		t.Fatal(err)
	}
	if status != "failed" || code == nil || *code != "UPSTREAM_NETWORK_ERROR" ||
		reason == nil || *reason != "NETWORK_ERROR" || !finished {
		t.Fatalf("exhausted upstream failure: status=%s code=%v reason=%v finished=%t", status, code, reason, finished)
	}
}

func TestSavePendingSourceOnlyReplacesOlderObservation(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	ctx := t.Context()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	observed := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	original := objectOf([]byte("original source")).SHA256
	replacement := objectOf([]byte("replacement source")).SHA256
	for _, step := range []struct {
		at           time.Time
		source, want string
	}{
		{observed, original, original},
		{observed.Add(-time.Second), replacement, original},
		{observed, replacement, original},
		{observed.Add(time.Second), replacement, replacement},
	} {
		if err := savePendingSource(ctx, tx, model.PendingSourceRetry{
			ProjectID: 7, RepoID: "repo", ObservedAt: step.at, SourceSHA256: step.source,
		}); err != nil {
			t.Fatal(err)
		}
		var got string
		if err := tx.QueryRowContext(ctx, `SELECT source_sha256 FROM sync.pending_source_retries WHERE project_id=7`).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != step.want {
			t.Fatalf("observation at %v: source = %s, want %s", step.at, got, step.want)
		}
	}
}
