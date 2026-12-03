package collection

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/model"
)

func TestPostgresRoundLifecycle(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	testURL, err := url.Parse(dsn)
	if err != nil {
		t.Fatal("invalid test database URL")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("invalid test database configuration")
	}
	defer admin.Close()
	name := "collection_" + uuid.NewString()[:8]
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec("DROP DATABASE " + name); err != nil {
			t.Error(err)
		}
	}()
	testURL.Path = "/" + name
	db, err := sql.Open("postgres", testURL.String())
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
	var manifest strings.Builder
	for id := 1000; id > 0; id-- {
		fmt.Fprintf(&manifest, "%d\r\n", id)
	}
	raw := []byte(manifest.String())
	digest := objectOf(raw).SHA256
	if _, err = p.Start(ctx, "fixture.txt", raw, "wrong-digest", 1, 2); err == nil {
		t.Fatal("accepted wrong manifest digest")
	}
	short := []byte("1\r\n")
	if _, err := p.Start(ctx, "short.txt", short, objectOf(short).SHA256, 1, 2); err == nil {
		t.Fatal("accepted a short manifest with the correct digest")
	}
	run, err := p.Start(ctx, "fixture.txt", raw, digest, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.RecordThrottle(ctx, run, model.ControlEvent{At: time.Now(), Action: model.ControlActionThrottle,
		Reason: "UPSTREAM_HTTP_429", PreviousRPS: 1, NewRPS: 0.5}); err != nil {
		t.Fatal(err)
	}
	var throttles, events int
	err = db.QueryRowContext(ctx, "SELECT throttle_count,jsonb_array_length(control_events) FROM mirror.collection_runs WHERE run_id=$1", run).Scan(&throttles, &events)
	if err != nil || throttles != 1 || events != 1 {
		t.Fatalf("throttle audit = %d, events = %d, error = %v", throttles, events, err)
	}
	var storedDigest string
	var count int
	err = db.QueryRowContext(ctx, "SELECT config_sha256, configured_project_count FROM mirror.collection_runs WHERE run_id=$1", run).Scan(&storedDigest, &count)
	if err != nil || storedDigest != digest || count != 1000 {
		t.Fatalf("run row: %s %d %v", storedDigest, count, err)
	}
	tasks, err := p.Claim(ctx, run, 1)
	if err != nil || len(tasks) != 1 || tasks[0].ProjectID != 1 {
		t.Fatalf("first claim: %v %v", tasks, err)
	}
	statuses, err := p.Statuses(ctx, run, []int64{1, 2, 1001})
	if err != nil || len(statuses) != 2 || statuses[1] != model.CollectionResultCollecting || statuses[2] != model.CollectionResultPending {
		t.Fatalf("batch statuses: %v %v", statuses, err)
	}
	tasks, err = p.Claim(ctx, run, 1)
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
