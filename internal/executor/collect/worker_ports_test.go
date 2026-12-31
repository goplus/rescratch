package collect

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/executor/upstream"
	"github.com/goplus/rescratch/internal/testpostgres"
)

const workerProject int64 = 382035329

type workerCatalog struct {
	publish func(int64, string, json.RawMessage) (archiveapi.Receipt, error)
}
type stageTransport func(*http.Request) (*http.Response, error)

func (f stageTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func (c *workerCatalog) Publish(_ context.Context, project int64, key string, body json.RawMessage) (archiveapi.Receipt, error) {
	return c.publish(project, key, body)
}

type workerMetadataTransport struct{}

func (workerMetadataTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Path != "/meta/382035329" {
		return nil, fmt.Errorf("unexpected Scratch request %s", req.URL.Path)
	}
	const metadata = `{"id":382035329,"public":true,"history":{"modified":"2026-01-02T00:00:00Z"}}`
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(metadata))}, nil
}

// Only the Sync ledger is real. Neither Scratch nor Git Server listens on a socket.
func workerWithPorts(t *testing.T) (*sql.DB, uuid.UUID, upstream.Config, *workerCatalog) {
	t.Helper()
	db := testpostgres.New(t, "../../../migrations")
	run := uuid.New()
	_, err := db.ExecContext(t.Context(), `INSERT INTO sync.collection_runs(run_id,config_path,configured_project_count,status,started_at,requested_rps,worker_count)
		VALUES($1,'test',1,'running',now(),1,1)`, run)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(t.Context(), `INSERT INTO sync.collection_run_results(run_id,project_id,status) VALUES($1,$2,'pending')`, run, workerProject)
	if err != nil {
		t.Fatal(err)
	}
	scratch := upstream.Config{Client: &http.Client{Transport: workerMetadataTransport{}}, Gate: &testGate{}, Attempts: 1, MaxBytes: 1024, Endpoints: upstream.Endpoints{Metadata: "https://scratch.invalid/meta"}}
	return db, run, scratch, &workerCatalog{}
}
