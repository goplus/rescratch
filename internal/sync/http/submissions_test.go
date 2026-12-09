package synchttp

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestScheduleSubmissionsGenericPlanUsesCursorIndex(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	ctx := t.Context()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO sync.schedule_submissions
		    (requested_by, client_request_id, status, attempt_count, started_at, updated_at, error_code)
		SELECT 'scheduler', i::text, 'failed', 1, '2026-12-01T00:00:00Z'::timestamptz + i * interval '1 second',
		       '2026-12-02T00:00:00Z', 'INVALID_PROJECT_LIST'
		FROM generate_series(1, 10000) AS s(i);
		ANALYZE sync.schedule_submissions;
		SET LOCAL plan_cache_mode = force_generic_plan;
		PREPARE submission_page AS `+listSubmissionsSQL); err != nil {
		t.Fatal(err)
	}

	var raw []byte
	if err := tx.QueryRowContext(ctx, `EXPLAIN (FORMAT JSON) EXECUTE submission_page(
		'2026-12-01T00:00:00Z', '2026-12-02T00:00:00Z', '', '2026-12-01T00:01:40Z', 100, 16)`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var explain []struct {
		Plan struct {
			Plans []struct {
				IndexName string `json:"Index Name"`
				IndexCond string `json:"Index Cond"`
			}
		}
	}
	if err := json.Unmarshal(raw, &explain); err != nil {
		t.Fatal(err)
	}
	if len(explain) == 1 && len(explain[0].Plan.Plans) == 1 {
		scan := explain[0].Plan.Plans[0]
		if scan.IndexName == "schedule_submissions_cursor_idx" &&
			strings.Contains(scan.IndexCond, "started_at >=") &&
			strings.Contains(scan.IndexCond, "ROW(started_at, submission_id) <") {
			return
		}
	}
	t.Fatalf("expected the time bound and cursor to constrain the index scan: %s", raw)
}
