package collection

import (
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/goplus/rescratch/model"
)

func TestPostgresRoundLifecycle(t *testing.T) {
	dsn := os.Getenv("RESCRATCH_COLLECTION_TEST_DSN")
	if dsn == "" {
		t.Skip("requires a dedicated empty PostgreSQL database")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	migration, err := os.ReadFile("../../migrations/001_mirror.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, string(migration)); err != nil {
		t.Fatal(err)
	}
	p := Postgres{DB: db}
	raw := []byte("2\r\n1\r\n")
	digest := objectOf(raw).SHA256
	if _, err = p.Start(ctx, "fixture.txt", raw, "wrong-digest", 1, 2); err == nil {
		t.Fatal("accepted wrong manifest digest")
	}
	run, err := p.Start(ctx, "fixture.txt", raw, digest, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	var storedDigest string
	var count int
	err = db.QueryRowContext(ctx, "SELECT config_sha256, configured_project_count FROM mirror.collection_runs WHERE run_id=$1", run).Scan(&storedDigest, &count)
	if err != nil || storedDigest != digest || count != 2 {
		t.Fatalf("run row: %s %d %v", storedDigest, count, err)
	}
	tasks, err := p.Claim(ctx, run, 1)
	if err != nil || len(tasks) != 1 || tasks[0].ProjectID != 1 {
		t.Fatalf("first claim: %v %v", tasks, err)
	}
	status, err := p.Status(ctx, run, 1)
	if err != nil || status != model.CollectionResultCollecting {
		t.Fatalf("claimed status: %s %v", status, err)
	}
	tasks, err = p.Claim(ctx, run, 2)
	if err != nil || len(tasks) != 1 || tasks[0].ProjectID != 2 {
		t.Fatalf("second claim: %v %v", tasks, err)
	}
	if done, err := p.Finish(ctx, run); done || err != nil {
		t.Fatalf("unfinished round: %t %v", done, err)
	}
	httpStatus := int16(200)
	err = p.Audit(ctx, model.RequestAttempt{RunID: run, ProjectID: 1, EndpointKind: model.EndpointMetadata,
		TargetIdentifier: "project:1", RequestedAt: time.Now(), HTTPStatus: &httpStatus, Succeeded: true})
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, "UPDATE mirror.collection_run_results SET status='complete',finished_at=NOW() WHERE run_id=$1", run)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := p.Finish(ctx, run); !done || err != nil {
		t.Fatalf("finished round: %t %v", done, err)
	}
}
