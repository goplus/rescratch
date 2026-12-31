package migrations_test

import (
	"database/sql"
	"encoding/json"
	"errors"
	"testing"

	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/lib/pq"
)

func TestDiscoveryMigration(t *testing.T) {
	db := testpostgres.New(t, ".")
	const want = "collection_facts,dispatch_batches,estimate_changes,event_cursors,heat_ranks,inbox,pending_ids,project_state,scan_ranges,submissions,targets,task_timings,usage_samples"
	var tables string
	if err := db.QueryRow(`SELECT string_agg(table_name,',' ORDER BY table_name) FROM information_schema.tables WHERE table_schema='discovery' AND table_type='BASE TABLE'`).Scan(&tables); err != nil || tables != want {
		t.Fatalf("discovery tables = %s, err = %v; want %s", tables, err, want)
	}

	t.Run("closed scan ranges and allocation cursor", func(t *testing.T) {
		tx := discoveryTx(t, db)
		discoveryExec(t, tx, `INSERT INTO discovery.scan_ranges(low_id, high_id, next_id) VALUES (1,100,100), (101,200,200)`)
		discoveryConstraint(t, tx, "23P01", `INSERT INTO discovery.scan_ranges(low_id,high_id,next_id) VALUES (100,101,101)`)
		for _, statement := range []string{
			`INSERT INTO discovery.scan_ranges(low_id,high_id,next_id) VALUES (0,1,1)`,
			`INSERT INTO discovery.scan_ranges(low_id,high_id,next_id) VALUES (300,299,299)`,
			`INSERT INTO discovery.scan_ranges(low_id,high_id,next_id) VALUES (300,400,401)`,
			`INSERT INTO discovery.scan_ranges(low_id,high_id,next_id) VALUES (300,400,298)`,
			`INSERT INTO discovery.scan_ranges(low_id,high_id,next_id) VALUES (9223372036854775807,9223372036854775807,9223372036854775807)`,
		} {
			discoveryConstraint(t, tx, "23514", statement)
		}
		discoveryExec(t, tx, `UPDATE discovery.scan_ranges SET next_id=0 WHERE low_id=1`)
		var low int64
		if err := tx.QueryRow(`SELECT low_id FROM discovery.scan_ranges WHERE next_id >= low_id ORDER BY high_id DESC LIMIT 1`).Scan(&low); err != nil || low != 101 {
			t.Fatalf("available range = %d, %v", low, err)
		}
	})

	t.Run("unique target and task-specific fields", func(t *testing.T) {
		tx := discoveryTx(t, db)
		discoveryExec(t, tx, `INSERT INTO discovery.targets(project_id,task_type,item_key,status) VALUES (100,'scratch.project.metadata.v1','','active')`)
		discoveryConstraint(t, tx, "23505", `INSERT INTO discovery.targets(project_id,task_type,item_key,status) VALUES (100,'scratch.project.metadata.v1','','blocked')`)
		discoveryExec(t, tx, `INSERT INTO discovery.targets(project_id,task_type,item_key,status) VALUES (100,'scratch.project.archive.v1','check','active')`)
		for _, statement := range []string{
			`UPDATE discovery.targets SET heat=0 WHERE task_type='scratch.project.metadata.v1'`,
			`UPDATE discovery.targets SET generation=-1`,
			`UPDATE discovery.targets SET retry_round=-1`,
			`UPDATE discovery.targets SET status='pending'`,
			`UPDATE discovery.targets SET applied_version_id=repeat('a',64) WHERE task_type='scratch.project.metadata.v1'`,
			`UPDATE discovery.targets SET observed_ref='obs-1' WHERE task_type='scratch.project.archive.v1'`,
			`UPDATE discovery.targets SET item_key='nonempty' WHERE task_type='scratch.project.metadata.v1'`,
		} {
			discoveryConstraint(t, tx, "23514", statement)
		}
		discoveryExec(t, tx, `UPDATE discovery.targets SET observed_ref='obs-2',applied_ref='obs-1',last_observed_at=now() WHERE task_type='scratch.project.metadata.v1'`)
		var observed, applied string
		var success sql.NullTime
		if err := tx.QueryRow(`SELECT observed_ref,applied_ref,last_success_at FROM discovery.targets WHERE task_type='scratch.project.metadata.v1'`).Scan(&observed, &applied, &success); err != nil || observed != "obs-2" || applied != "obs-1" || success.Valid {
			t.Fatalf("observation/save state = %q/%q/%v, %v", observed, applied, success, err)
		}
	})

	t.Run("one waiting submission per submitter and group", func(t *testing.T) {
		tx := discoveryTx(t, db)
		insertDiscoverySubmission(t, tx, "a", "scratch", "scratch-discovery", nil, nil, nil)
		discoveryConstraint(t, tx, "23505", `INSERT INTO discovery.submissions(work_key,spec,estimate) VALUES ('b',$1,'{}')`, discoverySpec(t, "b", "scratch", "scratch-discovery"))
		insertDiscoverySubmission(t, tx, "refresh", "scratch", "scratch-refresh", nil, nil, nil)
		insertDiscoverySubmission(t, tx, "other", "another", "scratch-discovery", nil, nil, nil)
		discoveryExec(t, tx, `UPDATE discovery.submissions SET retry_at=now() WHERE work_key='a'`)
		discoveryConstraint(t, tx, "23514", `UPDATE discovery.submissions SET task_id='c1' WHERE work_key='a'`)
		discoveryExec(t, tx, `UPDATE discovery.submissions SET task_id='c1',retry_at=NULL WHERE work_key='a'`)
		insertDiscoverySubmission(t, tx, "b", "scratch", "scratch-discovery", nil, nil, nil)
		var count int
		if err := tx.QueryRow(`SELECT count(*) FROM discovery.submissions WHERE applied_at IS NULL`).Scan(&count); err != nil || count != 4 {
			t.Fatalf("open submissions = %d, %v", count, err)
		}
		discoveryConstraint(t, tx, "23505", `UPDATE discovery.submissions SET task_id='c1' WHERE work_key='b'`)
	})

	t.Run("immutable snapshots and late task binding", func(t *testing.T) {
		tx := discoveryTx(t, db)
		insertDiscoverySubmission(t, tx, "original", "scratch", "scratch-discovery", nil, nil, nil)
		for _, statement := range []string{
			`UPDATE discovery.submissions SET spec=jsonb_set(spec,'{expected_value}','999')`,
			`UPDATE discovery.submissions SET estimate='{"formula":"different"}'`,
			`UPDATE discovery.submissions SET work_key='changed'`,
		} {
			discoveryConstraint(t, tx, "23514", statement)
		}
		discoveryExec(t, tx, `UPDATE discovery.submissions SET task_id='c1'`)
		discoveryExec(t, tx, `UPDATE discovery.submissions SET task_id='c1'`)
		discoveryConstraint(t, tx, "23514", `UPDATE discovery.submissions SET task_id='c2'`)
		discoveryConstraint(t, tx, "23514", `UPDATE discovery.submissions SET task_id=NULL`)
		discoveryExec(t, tx, `UPDATE discovery.submissions SET actual_usage='{"http_requests":0}',actual_duration_ms=5000,applied_at=now()`)
		var zero, missing bool
		var duration int64
		if err := tx.QueryRow(`SELECT actual_usage->'http_requests'='0'::jsonb,NOT actual_usage ? 'download_bytes',actual_duration_ms FROM discovery.submissions`).Scan(&zero, &missing, &duration); err != nil || !zero || !missing || duration != 5000 {
			t.Fatalf("usage = zero:%v missing:%v duration:%d, %v", zero, missing, duration, err)
		}
		for _, usage := range []string{`{"http_requests":-1}`, `{"http_requests":1.5}`, `{"http_requests":9223372036854775808}`, `{"cpu":1}`, `{"worker_ms":null}`, `[]`} {
			discoveryConstraint(t, tx, "23514", `UPDATE discovery.submissions SET actual_usage=$1`, usage)
		}
	})

	t.Run("target generation and unfinished target uniqueness", func(t *testing.T) {
		tx := discoveryTx(t, db)
		var target int64
		if err := tx.QueryRow(`INSERT INTO discovery.targets(project_id,task_type,item_key,generation,status) VALUES (100,'scratch.project.metadata.v1','',1,'active') RETURNING target_id`).Scan(&target); err != nil {
			t.Fatal(err)
		}
		for _, replacement := range []string{
			`'{"project_ids":[101]}'::jsonb`,
			`'{"project_ids":[100,101]}'::jsonb`,
		} {
			discoveryConstraint(t, tx, "23514", `INSERT INTO discovery.submissions(work_key,target_id,generation,spec,estimate) VALUES ('mismatch',$1,1,jsonb_set($2::jsonb,'{payload}',`+replacement+`),'{}')`, target, discoverySpec(t, "mismatch", "scratch", "scratch-refresh"))
		}
		insertDiscoverySubmission(t, tx, "g1", "scratch", "scratch-refresh", "c1", target, 1)
		discoveryConstraint(t, tx, "23514", `INSERT INTO discovery.submissions(work_key,task_id,target_id,generation,spec,estimate) VALUES ('stale','stale-task',$1,2,$2,'{}')`, target, discoverySpec(t, "stale", "scratch", "scratch-refresh"))
		discoveryExec(t, tx, `UPDATE discovery.targets SET generation=2 WHERE target_id=$1`, target)
		discoveryConstraint(t, tx, "23505", `INSERT INTO discovery.submissions(work_key,task_id,target_id,generation,spec,estimate) VALUES ('g2','c2',$1,2,$2,'{}')`, target, discoverySpec(t, "g2", "scratch", "scratch-refresh"))
		discoveryExec(t, tx, `UPDATE discovery.submissions SET outcome='superseded' WHERE work_key='g1'`)
		discoveryExec(t, tx, `UPDATE discovery.targets SET generation=1 WHERE target_id=$1`, target)
		discoveryConstraint(t, tx, "23505", `INSERT INTO discovery.submissions(work_key,task_id,target_id,generation,spec,estimate) VALUES ('same-generation','c3',$1,1,$2,'{}')`, target, discoverySpec(t, "same-generation", "scratch", "scratch-refresh"))
		discoveryExec(t, tx, `UPDATE discovery.targets SET generation=2 WHERE target_id=$1`, target)
		insertDiscoverySubmission(t, tx, "g2", "scratch", "scratch-refresh", "c2", target, 2)
		discoveryConstraint(t, tx, "23514", `INSERT INTO discovery.submissions(work_key,target_id,spec,estimate) VALUES ('unpaired',$1,$2,'{}')`, target, discoverySpec(t, "unpaired", "scratch", "scratch-refresh"))
		discoveryConstraint(t, tx, "23503", `INSERT INTO discovery.submissions(work_key,target_id,generation,spec,estimate) VALUES ('missing',999999,1,$1,'{}')`, discoverySpec(t, "missing", "scratch", "scratch-refresh"))
	})

	t.Run("required spec keys and rejection state", func(t *testing.T) {
		tx := discoveryTx(t, db)
		for _, key := range []string{"work_key", "submitter", "group", "task_type", "payload", "expected_value", "estimated_usage", "eligible_at"} {
			discoveryConstraint(t, tx, "23514", `INSERT INTO discovery.submissions(work_key,spec,estimate) VALUES ('invalid',$1::jsonb - $2::text,'{}')`, discoverySpec(t, "invalid", "scratch", "scratch-discovery"), key)
		}
		discoveryConstraint(t, tx, "23514", `INSERT INTO discovery.submissions(work_key,spec,estimate) VALUES ('different-key',$1,'{}')`, discoverySpec(t, "invalid", "scratch", "scratch-discovery"))
		discoveryConstraint(t, tx, "23514", `INSERT INTO discovery.submissions(work_key,spec,estimate) VALUES ('invalid',jsonb_set($1::jsonb,'{estimated_usage}','{}'),'{}')`, discoverySpec(t, "invalid", "scratch", "scratch-discovery"))
		insertDiscoverySubmission(t, tx, "rejected", "scratch", "scratch-discovery", nil, nil, nil)
		discoveryConstraint(t, tx, "23514", `UPDATE discovery.submissions SET rejection_reason='permission denied'`)
		discoveryConstraint(t, tx, "23514", `UPDATE discovery.submissions SET applied_at=now()`)
		discoveryExec(t, tx, `UPDATE discovery.submissions SET rejection_reason='permission denied',applied_at=now()`)
		insertDiscoverySubmission(t, tx, "next", "scratch", "scratch-discovery", nil, nil, nil)
		discoveryConstraint(t, tx, "23514", `UPDATE discovery.submissions SET outcome='rejected' WHERE work_key='rejected'`)
	})

	t.Run("pending sets are bounded disjoint and retain inaccessible history", func(t *testing.T) {
		tx := discoveryTx(t, db)
		insertDiscoverySubmission(t, tx, "origin", "scratch", "scratch-discovery", "c1", nil, nil)
		discoveryExec(t, tx, `INSERT INTO discovery.pending_ids(origin_key,reason,members,inaccessible_since,last_inaccessible_at,rescan_round) VALUES ('origin','inaccessible','{[1,4),[10,12)}','2026-01-01T00:00:00Z','2026-01-08T00:00:00Z',1)`)
		discoveryConstraint(t, tx, "23P01", `INSERT INTO discovery.pending_ids(origin_key,reason,members) VALUES ('origin','unknown','{[3,5)}')`)
		discoveryExec(t, tx, `INSERT INTO discovery.pending_ids(origin_key,reason,members) VALUES ('origin','unknown','{[4,10)}')`)
		for _, members := range []string{"{}", "{(,1)}", "{[20,)}", "{[0,1)}"} {
			discoveryConstraint(t, tx, "23514", `INSERT INTO discovery.pending_ids(origin_key,reason,members) VALUES ('origin','unknown',$1)`, members)
		}
		for _, statement := range []string{
			`INSERT INTO discovery.pending_ids(origin_key,reason,members) VALUES ('origin','inaccessible','{[20,21)}')`,
			`UPDATE discovery.pending_ids SET inaccessible_since=NULL WHERE reason='inaccessible'`,
			`UPDATE discovery.pending_ids SET last_inaccessible_at='2025-01-01T00:00:00Z' WHERE reason='inaccessible'`,
			`UPDATE discovery.pending_ids SET retry_round=-1`,
		} {
			discoveryConstraint(t, tx, "23514", statement)
		}
		discoveryConstraint(t, tx, "23503", `UPDATE discovery.pending_ids SET claimed_by='missing'`)
		discoveryExec(t, tx, `UPDATE discovery.pending_ids SET reason='unknown',retry_round=1,claimed_by='origin' WHERE reason='inaccessible'`)
		var retained bool
		if err := tx.QueryRow(`SELECT inaccessible_since='2026-01-01T00:00:00Z' AND last_inaccessible_at='2026-01-08T00:00:00Z' AND rescan_round=1 AND retry_round=1 FROM discovery.pending_ids WHERE claimed_by='origin'`).Scan(&retained); err != nil || !retained {
			t.Fatalf("history retained = %v, %v", retained, err)
		}
	})

	t.Run("inbox event before task binding and duplicate delivery", func(t *testing.T) {
		tx := discoveryTx(t, db)
		statement := `INSERT INTO discovery.inbox(event_id,task_id,result_ref,task_status,facts) VALUES ('e1','c1','results/c1','succeeded','{"version":1,"actual_usage":{"http_requests":0}}') ON CONFLICT(event_id) DO NOTHING`
		for _, want := range []int64{1, 0} {
			result, err := tx.Exec(statement)
			if err != nil {
				t.Fatal(err)
			}
			n, err := result.RowsAffected()
			if err != nil || n != want {
				t.Fatalf("inserted %d, %v; want %d", n, err, want)
			}
		}
		var unprocessed bool
		if err := tx.QueryRow(`SELECT processed_at IS NULL FROM discovery.inbox WHERE event_id='e1'`).Scan(&unprocessed); err != nil || !unprocessed {
			t.Fatalf("unprocessed = %v, %v", unprocessed, err)
		}
		insertDiscoverySubmission(t, tx, "late", "scratch", "scratch-discovery", nil, nil, nil)
		discoveryExec(t, tx, `UPDATE discovery.submissions SET task_id='c1' WHERE work_key='late'`)
		var key string
		if err := tx.QueryRow(`SELECT work_key FROM discovery.inbox JOIN discovery.submissions USING(task_id) WHERE event_id='e1'`).Scan(&key); err != nil || key != "late" {
			t.Fatalf("binding = %q, %v", key, err)
		}
		discoveryConstraint(t, tx, "23514", `INSERT INTO discovery.inbox(event_id,task_id,task_status,facts) VALUES ('no-result','c2','succeeded','{"version":1}')`)
		discoveryConstraint(t, tx, "23505", `INSERT INTO discovery.inbox(event_id,task_id,task_status,facts) VALUES ('e1','different','failed','{"version":1}')`)
	})

	t.Run("cursor compare and swap rejects stale page atomically", func(t *testing.T) {
		tx := discoveryTx(t, db)
		discoveryExec(t, tx, `INSERT INTO discovery.event_cursors(subscription_id) VALUES ('scratch')`)
		cursor := "opaque:/after?x=7"
		result, err := tx.Exec(`UPDATE discovery.event_cursors SET next_cursor=$1,revision=revision+1 WHERE subscription_id='scratch' AND revision=0`, cursor)
		if err != nil {
			t.Fatal(err)
		}
		if n, _ := result.RowsAffected(); n != 1 {
			t.Fatalf("updated %d cursors", n)
		}
		discoveryExec(t, tx, `SAVEPOINT stale_page`)
		discoveryExec(t, tx, `INSERT INTO discovery.inbox(event_id,task_id,task_status,facts) VALUES ('stale','c2','failed','{"version":1}')`)
		result, err = tx.Exec(`UPDATE discovery.event_cursors SET next_cursor='stale',revision=revision+1 WHERE subscription_id='scratch' AND revision=0`)
		if err != nil {
			t.Fatal(err)
		}
		if n, _ := result.RowsAffected(); n != 0 {
			t.Fatalf("stale revision updated %d rows", n)
		}
		discoveryExec(t, tx, `ROLLBACK TO SAVEPOINT stale_page`)
		var got string
		var revision, events int
		if err := tx.QueryRow(`SELECT next_cursor,revision,(SELECT count(*) FROM discovery.inbox) FROM discovery.event_cursors`).Scan(&got, &revision, &events); err != nil || got != cursor || revision != 1 || events != 0 {
			t.Fatalf("cursor %q rev %d events %d: %v", got, revision, events, err)
		}
		discoveryConstraint(t, tx, "23514", `UPDATE discovery.event_cursors SET revision=-1`)
	})
}

func discoveryTx(t *testing.T, db *sql.DB) *sql.Tx {
	t.Helper()
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}

func discoveryExec(t *testing.T, tx *sql.Tx, statement string, args ...any) {
	t.Helper()
	if _, err := tx.ExecContext(t.Context(), statement, args...); err != nil {
		t.Fatal(err)
	}
}

func discoveryConstraint(t *testing.T, tx *sql.Tx, code, statement string, args ...any) {
	t.Helper()
	discoveryExec(t, tx, "SAVEPOINT constraint_check")
	_, err := tx.ExecContext(t.Context(), statement, args...)
	discoveryExec(t, tx, "ROLLBACK TO SAVEPOINT constraint_check")
	var pgErr *pq.Error
	if !errors.As(err, &pgErr) || string(pgErr.Code) != code {
		t.Fatalf("want SQLSTATE %s, got %v", code, err)
	}
}

func discoverySpec(t *testing.T, key, submitter, group string) string {
	t.Helper()
	data, err := json.Marshal(map[string]any{
		"submitter":       submitter,
		"work_key":        key,
		"task_type":       "scratch.project.metadata.v1",
		"group":           group,
		"payload":         map[string]any{"project_ids": []int64{100}},
		"expected_value":  1,
		"estimated_usage": map[string]int64{"http_requests": 1, "download_bytes": 0, "upload_bytes": 0, "worker_ms": 1},
		"eligible_at":     "2026-01-01T00:00:00Z",
	})
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func insertDiscoverySubmission(t *testing.T, tx *sql.Tx, key, submitter, group string, taskID, targetID, generation any) {
	t.Helper()
	discoveryExec(t, tx, `INSERT INTO discovery.submissions(work_key,task_id,target_id,generation,spec,estimate) VALUES ($1,$2,$3,$4,$5,'{}')`, key, taskID, targetID, generation, discoverySpec(t, key, submitter, group))
}
