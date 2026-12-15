package synchttp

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
	api "github.com/goplus/rescratch/api/sync"
	"github.com/goplus/rescratch/internal/sync/collect"
	"github.com/goplus/rescratch/internal/sync/upstream"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/lib/pq"
)

const testScheduler = "test_scheduler_123456"
const testReader = "test_reader_12345678"

func setup(t *testing.T) (Service, http.Handler) {
	t.Helper()
	db := testpostgres.New(t, "../../../migrations")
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
	if _, ok := p.Items[0]["relatedCollection"]; ok {
		t.Fatal(p.Items)
	}
	next := expect(t, h, "GET", summary+"/results?limit=1&marker="+p.Next, testReader, nil, 200)
	if strings.Contains(string(next), "nextMarker") || !strings.Contains(string(next), `"projectId": 9`) && !strings.Contains(string(next), `"projectId":9`) {
		t.Fatal(string(next))
	}
	expect(t, h, "GET", summary+"/results?status=failed&marker="+p.Next, testReader, nil, 400)
	_, err := s.DB.Exec(`UPDATE sync.collection_run_results SET phase='publishing',status='failed',finished_at=now(),error_code='FAILED',
 receipt_json='{"historyId":null}',related_collection='{"comments":{"complete":false,"failures":[{"stage":"publication","reason":"project_unconfirmed"}]}}' WHERE project_id=9`)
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
	var report api.ReportPage[api.CollectionRunItemResponse]
	if err := json.Unmarshal(result, &report); err != nil || len(report.Items) != 1 || report.Items[0].RelatedCollection == nil {
		t.Fatal(string(result), err)
	}
	comments := report.Items[0].RelatedCollection.Comments
	if comments.Complete || len(comments.Failures) != 1 || comments.Failures[0].Reason != "project_unconfirmed" {
		t.Fatal(comments)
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

func TestRejectMalformedTaskWithoutWritingRun(t *testing.T) {
	s, handler := setup(t)
	const valid = `{"clientRequestId":"batch","source":"fixed","projectIds":[1]}`
	for _, tc := range []struct{ name, query, media, body, code string }{
		{"query on submit", "?limit=1", "application/json", valid, "INVALID_ARGUMENT"},
		{"wrong media", "", "text/plain", valid, "UNSUPPORTED_MEDIA_TYPE"},
		{"malformed JSON", "", "application/json", "{", "INVALID_ARGUMENT"},
		{"second JSON value", "", "application/json", valid + "{}", "INVALID_ARGUMENT"},
		{"unknown field", "", "application/json", strings.Replace(valid, "}", `,"runId":"ignored"}`, 1), "INVALID_ARGUMENT"},
		{"body exceeds limit", "", "application/json", valid + strings.Repeat(" ", 4096), "INVALID_ARGUMENT"},
		{"malformed checksum", "", "application/json", strings.Replace(valid, "}", `,"configSha256":"zz"}`, 1), "INVALID_ARGUMENT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("POST", api.RunsPath+tc.query, strings.NewReader(tc.body))
			req.Header.Set("Authorization", "Bearer "+testScheduler)
			req.Header.Set("Content-Type", tc.media)
			rr := httptest.NewRecorder()
			handler.ServeHTTP(rr, req)
			var problem struct{ Code, RequestID string }
			status := http.StatusBadRequest
			if tc.code == "UNSUPPORTED_MEDIA_TYPE" {
				status = http.StatusUnsupportedMediaType
			}
			if err := json.Unmarshal(rr.Body.Bytes(), &problem); err != nil || rr.Code != status || problem.Code != tc.code || problem.RequestID == "" || problem.RequestID != rr.Header().Get("X-Request-ID") {
				t.Fatalf("%d %s", rr.Code, rr.Body)
			}
		})
	}
	var runs int
	if err := s.DB.QueryRow("SELECT count(*) FROM sync.collection_runs").Scan(&runs); err != nil || runs != 0 {
		t.Fatalf("invalid submissions created %d runs: %v", runs, err)
	}
}

func TestReportsRejectInvalidRoutesAndCursors(t *testing.T) {
	_, handler := setup(t)
	id := uuid.NewString()
	run := api.RunsPath + "/" + id
	badRunsMarker := encodeCursor(cursor{Version: 1, Resource: "runs", BeforeID: id})
	badResultsMarker := encodeCursor(cursor{Version: 1, Resource: "results", RunID: id, AfterID: -1})
	for _, tc := range []struct {
		method, path string
		status       int
		code         string
	}{
		{"PUT", run, 405, "METHOD_NOT_ALLOWED"},
		{"GET", "/unrelated", 404, "ROUTE_NOT_FOUND"},
		{"GET", run + "/unknown", 404, "ROUTE_NOT_FOUND"},
		{"GET", api.RunsPath + "/bad-run", 400, "INVALID_ARGUMENT"},
		{"GET", api.RunsPath + "?limit=%zz", 400, "INVALID_ARGUMENT"},
		{"GET", api.RunsPath + "?limit=1&limit=2", 400, "INVALID_ARGUMENT"},
		{"GET", api.RunsPath + "?limit=201", 400, "INVALID_ARGUMENT"},
		{"GET", api.RunsPath + "?marker=" + badRunsMarker, 400, "INVALID_MARKER"},
		{"GET", run + "/results?marker=" + badResultsMarker, 400, "INVALID_MARKER"},
		{"GET", run + "/results?status=typo", 400, "INVALID_ARGUMENT"},
		{"GET", run + "/request-stats?limit=1", 400, "INVALID_ARGUMENT"},
		{"GET", run, 404, "COLLECTION_RUN_NOT_FOUND"},
		{"GET", run + "/results?status=failed", 404, "COLLECTION_RUN_NOT_FOUND"},
		{"GET", run + "/request-stats", 404, "COLLECTION_RUN_NOT_FOUND"},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			data := expect(t, handler, tc.method, tc.path, testReader, nil, tc.status)
			var problem struct{ Code string }
			if err := json.Unmarshal(data, &problem); err != nil || problem.Code != tc.code {
				t.Fatalf("got %s, want %s", data, tc.code)
			}
		})
	}
}

func TestSubmitResultInsertFailureRollsBack(t *testing.T) {
	s, handler := setup(t)
	if _, err := s.DB.Exec("ALTER TABLE sync.collection_run_results ADD CHECK (project_id <> 2)"); err != nil {
		t.Fatal(err)
	}
	req := api.SubmitRequest{Source: "fixed", ClientRequestID: "safe-retry", ProjectIDs: []int64{1, 2}}
	body := expect(t, handler, "POST", api.RunsPath, testScheduler, req, 503)
	if !strings.Contains(string(body), "SYNC_UNAVAILABLE") || strings.Contains(string(body), "constraint") {
		t.Fatal(string(body))
	}
	var runs, results int
	if err := s.DB.QueryRow("SELECT (SELECT count(*) FROM sync.collection_runs), (SELECT count(*) FROM sync.collection_run_results)").Scan(&runs, &results); err != nil || runs != 0 || results != 0 {
		t.Fatalf("failed submit left runs=%d results=%d: %v", runs, results, err)
	}
	req.ProjectIDs = []int64{1}
	expect(t, handler, "POST", api.RunsPath, testScheduler, req, 202)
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

func TestStartupWorkersReplaceRecordedCount(t *testing.T) {
	s, handler := setup(t)
	s.Workers = 3
	ctx := t.Context()
	run, _, err := s.submit(ctx, "scheduler", api.SubmitRequest{Source: "fixed", ClientRequestID: "workers", ProjectIDs: []int64{1}})
	if err != nil {
		t.Fatal(err)
	}
	// 已存在的轮次记录的旧并发不再生效，启动参数覆盖并保留被替换的值。
	if _, err = s.DB.Exec(`UPDATE sync.collection_runs SET worker_count=8 WHERE run_id=$1`, run.RunID); err != nil {
		t.Fatal(err)
	}
	applied := make(chan [2]int, 1)
	worker := runFunc(func(_ context.Context, id uuid.UUID, capacity, workers int) error {
		if id != run.RunID {
			t.Errorf("worker run = %s", id)
		}
		applied <- [2]int{capacity, workers}
		return nil
	})
	progressed, err := s.drive(ctx, worker)
	if err != nil || !progressed {
		t.Fatalf("drive = %t, %v", progressed, err)
	}
	if got := <-applied; got != [2]int{3, 3} {
		t.Fatalf("worker started with %v", got)
	}
	var workers, previous int
	if err = s.DB.QueryRow(`SELECT worker_count,worker_count_previous FROM sync.collection_runs WHERE run_id=$1`, run.RunID).
		Scan(&workers, &previous); err != nil || workers != 3 || previous != 8 {
		t.Fatalf("recorded workers = %d, previous = %d, %v", workers, previous, err)
	}
	var summary struct {
		WorkerCount         int
		WorkerCountPrevious int
	}
	body := expect(t, handler, "GET", api.RunsPath+"/"+run.RunID.String(), testReader, nil, 200)
	if err = json.Unmarshal(body, &summary); err != nil || summary.WorkerCount != 3 || summary.WorkerCountPrevious != 8 {
		t.Fatalf("summary = %s", body)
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
	if _, err := s.DB.Exec(`UPDATE sync.collection_run_results SET status='collecting',started_at=now()-interval '1 hour';
ALTER TABLE sync.collection_run_results ADD CONSTRAINT test_reset_fails CHECK (status<>'pending') NOT VALID`); err != nil {
		t.Fatal(err)
	}
	worker := collect.NewWorker(s.DB, upstream.Config{}, nil, nil, time.Minute)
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

func TestStageStatsRoute(t *testing.T) {
	s, h := setup(t)
	var run api.Run
	if err := json.Unmarshal(expect(t, h, "POST", api.RunsPath, testScheduler, api.SubmitRequest{Source: "fixed-list", ClientRequestID: "stages", ProjectIDs: []int64{1, 2, 3}}, 202), &run); err != nil {
		t.Fatal(err)
	}
	path := api.RunsPath + "/" + run.RunID.String() + "/stage-stats"
	expect(t, h, "GET", path, "", nil, 401)
	expect(t, h, "GET", api.RunsPath+"/"+uuid.NewString()+"/stage-stats", testReader, nil, 404)
	if got := strings.TrimSpace(string(expect(t, h, "GET", path, testReader, nil, 200))); got != "{}" {
		t.Fatalf("old rows: %s", got)
	}
	_, err := s.DB.Exec(`UPDATE sync.collection_run_results SET stage_stats=CASE project_id
 WHEN 1 THEN '{"assets":{"samples":2,"totalMs":400,"maxMs":300},"waitGate":{"samples":1,"totalMs":0,"maxMs":0}}'::jsonb
 WHEN 2 THEN '{"assets":{"samples":1,"totalMs":200,"maxMs":200}}'::jsonb END WHERE run_id=$1`, run.RunID)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]map[string]int
	if err := json.Unmarshal(expect(t, h, "GET", path, testReader, nil, 200), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]map[string]int{"assets": {"samples": 3, "totalMs": 600, "maxMs": 300}, "waitGate": {"samples": 1, "totalMs": 0, "maxMs": 0}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("aggregate=%v", got)
	}
}
