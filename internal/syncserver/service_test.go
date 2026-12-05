package syncserver

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/repository"
	api "github.com/goplus/rescratch/api/sync"
	"github.com/goplus/rescratch/internal/syncserver/collection"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/lib/pq"
)

const testScheduler = "test_scheduler_123456"
const testReader = "test_reader_12345678"

func setup(t *testing.T) (Service, http.Handler) {
	t.Helper()
	db := testpostgres.New(t, "../../migrations")
	s := Service{DB: db, MaxProjects: 3, RPS: 1, Workers: 1}
	handler, err := NewHandler(s, testScheduler, testReader)
	if err != nil {
		t.Fatal(err)
	}
	return s, handler
}
func call(h http.Handler, method, path, token string, body any) *httptest.ResponseRecorder {
	data, _ := json.Marshal(body)
	req := httptest.NewRequest(method, path, bytes.NewReader(data))
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	out := httptest.NewRecorder()
	h.ServeHTTP(out, req)
	return out
}
func expect(t *testing.T, h http.Handler, method, path, token string, body any, code int) []byte {
	t.Helper()
	out := call(h, method, path, token, body)
	if out.Code != code {
		t.Fatalf("%s %s: got %d %s want %d", method, path, out.Code, out.Body.String(), code)
	}
	return out.Body.Bytes()
}
func TestSubmitReplayAndConcurrency(t *testing.T) {
	s, h := setup(t)
	req := api.SubmitRequest{ClientRequestID: "batch", Source: "fixed-list", ProjectIDs: []int64{2, 1}}
	expect(t, h, "POST", api.RunsPath, testReader, req, 403)
	expect(t, h, "GET", api.RunsPath, "wrong", nil, 401)
	for _, ids := range [][]int64{nil, {0}, {2, 2}, {1, 2, 3, 4}} {
		invalid := req
		invalid.ProjectIDs = ids
		expect(t, h, "POST", api.RunsPath, testScheduler, invalid, 400)
	}
	var wg sync.WaitGroup
	submitted := make(chan *httptest.ResponseRecorder, 8)
	for range 8 {
		wg.Add(1)
		go func() { defer wg.Done(); submitted <- call(h, "POST", api.RunsPath, testScheduler, req) }()
	}
	wg.Wait()
	close(submitted)
	var run api.Run
	created := 0
	for rr := range submitted {
		if rr.Code == 202 {
			created++
		} else if rr.Code != 200 {
			t.Fatalf("submit: %d %s", rr.Code, rr.Body.String())
		}
		var result api.Run
		if err := json.Unmarshal(rr.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if run.RunID != uuid.Nil && result != run {
			t.Fatalf("replay changed: %+v / %+v", run, result)
		}
		run = result
	}
	if created != 1 || run.ProjectCount != 2 || run.ResultsPath != api.RunsPath+"/"+run.RunID.String()+"/results" {
		t.Fatal(created, run)
	}
	req.Source = "rescan"
	req.ProjectIDs = []int64{1, 2}
	expect(t, h, "POST", api.RunsPath, testScheduler, req, 200)
	req.ProjectIDs = []int64{2}
	for _, tc := range []struct{ key, code string }{{"batch", "REQUEST_MISMATCH"}, {"other", "RUN_ACTIVE"}} {
		req.ClientRequestID = tc.key
		body := expect(t, h, "POST", api.RunsPath, testScheduler, req, 409)
		if !strings.Contains(string(body), tc.code) {
			t.Fatal(string(body))
		}
	}
	var source, caller string
	var count int
	if err := s.DB.QueryRow("SELECT config_path,requested_by,(SELECT count(*) FROM sync.collection_run_results) FROM sync.collection_runs").Scan(&source, &caller, &count); err != nil || count != 2 || source != "fixed-list" || caller != "scheduler" {
		t.Fatal(source, caller, count, err)
	}
}
func TestReportsAndFixedReceipt(t *testing.T) {
	s, h := setup(t)
	var run api.Run
	body := expect(t, h, "POST", api.RunsPath, testScheduler, api.SubmitRequest{Source: "fixed", ClientRequestID: "r", ProjectIDs: []int64{9, 8}}, 202)
	if err := json.Unmarshal(body, &run); err != nil {
		t.Fatal(err)
	}
	summary := api.RunsPath + "/" + run.RunID.String()
	first := expect(t, h, "GET", summary+"/results?limit=1", testReader, nil, 200)
	var p struct {
		Items []map[string]any `json:"items"`
		Next  string           `json:"nextMarker"`
	}
	if err := json.Unmarshal(first, &p); err != nil || len(p.Items) != 1 || p.Next == "" || p.Items[0]["projectId"] != float64(8) {
		t.Fatal(string(first), err)
	}
	if phase, ok := p.Items[0]["phase"]; !ok || phase != nil || !reflect.DeepEqual(p.Items[0]["missingAssets"], []any{}) {
		t.Fatal(p.Items)
	}
	if _, ok := p.Items[0]["receipt"]; ok {
		t.Fatal(p.Items)
	}
	next := expect(t, h, "GET", summary+"/results?limit=1&marker="+p.Next, testReader, nil, 200)
	if strings.Contains(string(next), "nextMarker") || !strings.Contains(string(next), `"projectId": 9`) && !strings.Contains(string(next), `"projectId":9`) {
		t.Fatal(string(next))
	}
	expect(t, h, "GET", summary+"/results?status=failed&marker="+p.Next, testReader, nil, 400)
	_, err := s.DB.Exec(`UPDATE sync.collection_run_results SET phase='publishing',status='failed',finished_at=now(),error_code='FAILED',receipt_json='{"historyId":null}' WHERE project_id=9`)
	if err != nil {
		t.Fatal(err)
	}
	result := expect(t, h, "GET", summary+"/results?status=failed", testReader, nil, 200)
	p.Items = nil
	if err = json.Unmarshal(result, &p); err != nil || len(p.Items) != 1 {
		t.Fatal(string(result), err)
	}
	if !reflect.DeepEqual(p.Items[0]["receipt"], map[string]any{"historyId": nil}) || p.Items[0]["phase"] != "publishing" || p.Items[0]["errorCode"] != "FAILED" {
		t.Fatal(p.Items)
	}
	if _, err = s.DB.Exec(`UPDATE sync.collection_runs SET control_events='[{"action":"pause","reason":"test"}]',pause_count=1`); err != nil {
		t.Fatal(err)
	}
	var details struct {
		PhaseCounts   map[string]int
		ConfigSHA256  *string
		ControlEvents []map[string]string
		FailedCount   int
	}
	body = expect(t, h, "GET", summary, testReader, nil, 200)
	if err = json.Unmarshal(body, &details); err != nil || details.FailedCount != 1 || details.ConfigSHA256 != nil || details.PhaseCounts["publishing"] != 1 || len(details.ControlEvents) != 1 {
		t.Fatal(string(body), err)
	}
	_, err = s.DB.Exec(`INSERT INTO sync.request_attempts(run_id,project_id,endpoint_kind,target_identifier,requested_at,duration_ms,retry_number,succeeded) VALUES($1,9,'metadata','project:9',now(),12,1,false)`, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	stats := expect(t, h, "GET", summary+"/request-stats", testReader, nil, 200)
	var aggregate struct{ Items []map[string]any }
	if err = json.Unmarshal(stats, &aggregate); err != nil || len(aggregate.Items) != 1 {
		t.Fatal(string(stats), err)
	}
	row := aggregate.Items[0]
	if row["firstByteP50Ms"] != nil || row["requestCount"] != float64(1) || row["retryCount"] != float64(1) || row["durationP95Ms"] != float64(12) {
		t.Fatal(row)
	}
	if _, err = s.DB.Exec("UPDATE sync.collection_runs SET status='succeeded',finished_at=now()"); err != nil {
		t.Fatal(err)
	}
	expect(t, h, "POST", api.RunsPath, testScheduler, api.SubmitRequest{Source: "next", ClientRequestID: "r2", ProjectIDs: []int64{7}}, 202)
	runs := expect(t, h, "GET", api.RunsPath+"?limit=1", testReader, nil, 200)
	p.Next = ""
	if err = json.Unmarshal(runs, &p); err != nil || p.Next == "" {
		t.Fatal(string(runs), err)
	}
	older := expect(t, h, "GET", api.RunsPath+"?limit=1&marker="+url.QueryEscape(p.Next), testReader, nil, 200)
	if !strings.Contains(string(older), run.RunID.String()) || strings.Contains(string(older), "nextMarker") {
		t.Fatal(string(older))
	}
	expect(t, h, "GET", api.RunsPath+"/"+uuid.NewString()+"/results", testReader, nil, 404)
}

type runFunc func(context.Context, uuid.UUID, int, int) error

func (f runFunc) Run(ctx context.Context, id uuid.UUID, c, w int) error { return f(ctx, id, c, w) }
func TestWorkerClaimsPersistedRunOnce(t *testing.T) {
	s, _ := setup(t)
	ctx := t.Context()
	run, _, err := s.submit(ctx, "scheduler", api.SubmitRequest{Source: "fixed", ClientRequestID: "recover", ProjectIDs: []int64{1}})
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	worker := runFunc(func(ctx context.Context, id uuid.UUID, c, w int) error {
		if id != run.RunID || w != 1 || c < 1 {
			return sql.ErrNoRows
		}
		close(entered)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		}
	})
	go func() { _, err := s.drive(ctx, worker); done <- err }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not start")
	}
	progressed, err := s.drive(ctx, worker)
	close(release)
	if err != nil || progressed {
		t.Fatal(progressed, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	_, err = s.DB.Exec(`UPDATE sync.collection_runs SET control_events=jsonb_build_array(jsonb_build_object('action','pause','resume_at',now()+interval '1 hour'))`)
	if err != nil {
		t.Fatal(err)
	}
	progressed, err = s.drive(ctx, worker)
	if progressed || err != nil {
		t.Fatal(progressed, err)
	}
}

func TestWorkerDatabaseFailureKeepsRunRecoverable(t *testing.T) {
	s, _ := setup(t)
	ctx := t.Context()
	req := api.SubmitRequest{Source: "fixed", ClientRequestID: "first", ProjectIDs: []int64{1}}
	run, _, err := s.submit(ctx, "scheduler", req)
	if err != nil {
		t.Fatal(err)
	}
	// The interrupted task must return to pending before another HTTP attempt.
	if _, err := s.DB.Exec(`UPDATE sync.collection_run_results SET status='collecting';
ALTER TABLE sync.collection_run_results ADD CONSTRAINT test_reset_fails CHECK (status<>'pending') NOT VALID`); err != nil {
		t.Fatal(err)
	}
	worker := collection.NewWorker(s.DB, collection.Scratch{}, repository.RepositoryClient{}, time.Minute)
	_, err = s.drive(ctx, worker)
	var pgError *pq.Error
	if !errors.As(err, &pgError) || pgError.Constraint != "test_reset_fails" {
		t.Fatalf("expected task reset to fail: %v", err)
	}
	var active bool
	err = s.DB.QueryRow(`SELECT r.status='running' AND t.status='collecting' AND t.finished_at IS NULL AND t.receipt_json IS NULL
FROM sync.collection_runs r JOIN sync.collection_run_results t USING(run_id) WHERE r.run_id=$1`, run.RunID).Scan(&active)
	if err != nil || !active {
		t.Fatal(active, err)
	}
	req.ClientRequestID = "second"
	if _, _, err = s.submit(ctx, "scheduler", req); !errors.Is(err, errActive) {
		t.Fatalf("unexpected submission after failure: %v", err)
	}
}
