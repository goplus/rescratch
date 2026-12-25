package web

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"

	executorapi "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/executor/history/http"
	"github.com/goplus/rescratch/internal/testpostgres"
)

// Exercise both sides of the reports contract, including cursors emitted by Executor.
func TestAdminReportsThroughExecutor(t *testing.T) {
	const publicToken = "web-admin-test-token"
	const readToken = "executor-read-test-token"
	db := testpostgres.New(t, "../../../migrations")
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("SET TIME ZONE 'UTC'"); err != nil {
		t.Fatal(err)
	}
	executorHandler, err := historyhttp.NewHandler(historyhttp.Service{DB: db, MaxProjects: 3, Workers: 1, RPS: 1}, "scheduler-test-token", readToken)
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+readToken {
			t.Errorf("proxy forwarded wrong credentials")
			w.WriteHeader(401)
			return
		}
		executorHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(upstream.Close)
	const older = "00000000-0000-0000-0000-000000000011"
	const recent = "00000000-0000-0000-0000-000000000012"
	if _, err := db.Exec(`INSERT INTO sync.collection_runs(run_id,config_path,config_sha256,configured_project_count,status,started_at,requested_rps,worker_count)
 VALUES('00000000-0000-0000-0000-000000000011','private-list',repeat('a',64),1,'succeeded','2026-01-01',1,1),
 ('00000000-0000-0000-0000-000000000012','private-list',NULL,3,'running','2026-01-02',1,1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sync.collection_run_results(run_id,project_id,status,phase,finished_at,receipt_json)
 VALUES($1,20,'complete','publishing','2026-01-03 04:05:06.000123+00','{"publicationId":"publish-20","projectId":20,"commitId":"fixed","filesComplete":true,"serverExtension":{"roundTrip":true}}'),
 ($1,40,'complete','publishing','2026-01-03 04:05:06.000123+00',NULL),($1,60,'pending',NULL,NULL,NULL)`, recent); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sync.request_attempts(run_id,project_id,endpoint_kind,target_identifier,requested_at,duration_ms,http_status,retry_number,succeeded)
 VALUES ($1,20,'metadata','private-source',now(),0,429,1,false)`, recent); err != nil {
		t.Fatal(err)
	}
	reports, err := NewExecutorReports(upstream.URL, readToken, "EXECUTOR_READ_TOKEN")
	if err != nil {
		t.Fatal(err)
	}
	reader, _ := historyFixture(t)
	auth := authorizerFunc(func(_ context.Context, token string) (bool, error) {
		switch token {
		case publicToken:
			return true, nil
		case "authenticated-viewer":
			return false, nil
		default:
			return false, ErrUnauthenticated
		}
	})
	h, err := testHandler(reader, false, WithAdminAuthorizer(auth), WithExecutorReports(reports), WithStatsCacheTTL(0))
	if err != nil {
		t.Fatal(err)
	}
	const base = "/api/v1/admin/collection-runs"
	get := func(path, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", base+path, nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	decode := func(path string, out any) {
		t.Helper()
		w := get(path, publicToken)
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), out) != nil {
			t.Fatalf("GET %s: %d %s", path, w.Code, w.Body)
		}
		if strings.Contains(w.Body.String(), "private-") {
			t.Fatalf("private field in public report: %s", w.Body)
		}
	}
	checkReportSamples(t, executorHandler, h, readToken, publicToken)
	var first, second api.ListCollectionRunsResponse
	decode("?limit=01", &first)
	if len(first.Items) != 1 || first.Items[0].RunID != recent || first.Items[0].ConfigSHA256 != nil || first.Limit != 1 || first.NextMarker == "" {
		t.Fatalf("first run page: %+v", first)
	}
	decode("?limit=1&marker="+url.QueryEscape(first.NextMarker), &second)
	if len(second.Items) != 1 || second.Items[0].RunID != older || second.Items[0].ConfigSHA256 == nil || *second.Items[0].ConfigSHA256 != strings.Repeat("a", 64) || second.NextMarker != "" {
		t.Fatalf("second run page: %+v", second)
	}
	var detail api.CollectionRunSummaryResponse
	path := "/" + recent
	decode(path, &detail)
	if detail.RunID != recent || detail.PendingCount != 1 || detail.CompleteCount != 2 || detail.PhaseCounts["publishing"] != 2 {
		t.Fatalf("run detail: %+v", detail)
	}
	var firstResults, nextResults api.ListCollectionRunResultsResponse
	resultPath := path + "/results?status=complete&limit=01"
	decode(resultPath, &firstResults)
	if len(firstResults.Items) != 1 || firstResults.NextMarker == "" {
		t.Fatalf("first result page: %+v", firstResults)
	}
	item := firstResults.Items[0]
	if item.ProjectID != 20 || item.Phase == nil || *item.Phase != "publishing" {
		t.Fatalf("result fields: %+v", item)
	}
	privateRequest := httptest.NewRequest("GET", executorapi.HistoryRunsPath+path+"/results?status=complete&limit=1", nil)
	privateRequest.Header.Set("Authorization", "Bearer "+readToken)
	privateResult := httptest.NewRecorder()
	executorHandler.ServeHTTP(privateResult, privateRequest)
	var privatePage api.ListCollectionRunResultsResponse
	if privateResult.Code != 200 || json.Unmarshal(privateResult.Body.Bytes(), &privatePage) != nil || len(privatePage.Items) != 1 {
		t.Fatalf("private first page: %d %s", privateResult.Code, privateResult.Body)
	}
	if !bytes.Equal(item.Receipt, privatePage.Items[0].Receipt) ||
		!bytes.Contains(item.Receipt, []byte(`"serverExtension":{"roundTrip":true}`)) ||
		bytes.Contains(item.Receipt, []byte("0001-01-01")) {
		t.Fatalf("receipt changed through proxy: got %s, want %s", item.Receipt, privatePage.Items[0].Receipt)
	}
	decode(resultPath+"&marker="+url.QueryEscape(firstResults.NextMarker), &nextResults)
	if len(nextResults.Items) != 1 || nextResults.Items[0].ProjectID != 40 || nextResults.Items[0].Receipt != nil || nextResults.NextMarker != "" {
		t.Fatalf("second result page: %+v", nextResults)
	}
	assertError(t, get(path+"/results?status=failed&marker="+url.QueryEscape(firstResults.NextMarker), publicToken), 400, "INVALID_MARKER")
	var stats api.GetRunRequestStatsResponse
	decode(path+"/request-stats", &stats)
	if stats.RunID != recent || len(stats.Items) != 1 || stats.Items[0].Status429Count != 1 || stats.Items[0].FirstByteP50Ms != nil || stats.Items[0].DurationP95Ms == nil || *stats.Items[0].DurationP95Ms != 0 {
		t.Fatalf("stats: %+v", stats)
	}
	// A live public administrator cannot turn Web's private read token into a scheduler credential.
	submit := httptest.NewRequest("POST", executorapi.HistoryRunsPath, nil)
	submit.Header.Set("Authorization", "Bearer "+readToken)
	w := httptest.NewRecorder()
	executorHandler.ServeHTTP(w, submit)
	if w.Code != http.StatusForbidden {
		t.Fatalf("Executor accepted read token for submission: %d", w.Code)
	}
	for _, suffix := range []string{"", "/results", "/request-stats"} {
		assertError(t, get("/"+run1+suffix, publicToken), 404, "COLLECTION_RUN_NOT_FOUND")
	}
	upstream.Close()
	for _, resource := range []string{"", path, path + "/results", path + "/request-stats"} {
		assertError(t, get(resource, readToken), 401, "UNAUTHENTICATED")
		assertError(t, get(resource, "authenticated-viewer"), 403, "PERMISSION_DENIED")
		assertError(t, get(resource, publicToken), 503, "SERVICE_UNAVAILABLE")
	}
}

// Both endpoints preserve stored receipts. The Web response normalizes report timestamps.
func checkReportSamples(t *testing.T, private, public http.Handler, readToken, adminToken string) {
	t.Helper()
	var samples []struct {
		Name, Path, Code string
		Status           int
		Body, WebBody    json.RawMessage
	}
	fixture, err := os.ReadFile("../../../api/executor/testdata/reports.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(fixture, &samples); err != nil {
		t.Fatal(err)
	}
	for _, sample := range samples {
		for _, endpoint := range []struct {
			name, base, token string
			h                 http.Handler
			want              json.RawMessage
		}{
			{"executor", executorapi.HistoryRunsPath, readToken, private, sample.Body},
			{"web", "/api/v1/admin/collection-runs", adminToken, public, sample.WebBody},
		} {
			t.Run(sample.Name+"/"+endpoint.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, endpoint.base+sample.Path, nil)
				req.Header.Set("Authorization", "Bearer "+endpoint.token)
				out := httptest.NewRecorder()
				endpoint.h.ServeHTTP(out, req)
				if out.Code != sample.Status {
					t.Fatalf("status %d, want %d: %s", out.Code, sample.Status, out.Body)
				}
				if sample.Code != "" {
					var failure executorapi.ErrorResponse
					if err := json.Unmarshal(out.Body.Bytes(), &failure); err != nil || failure.Code != sample.Code || failure.RequestID == "" || failure.RequestID != out.Header().Get("X-Request-ID") {
						t.Fatalf("invalid error: %s", out.Body)
					}
					return
				}
				expected := endpoint.want
				if len(expected) == 0 {
					expected = sample.Body
				}
				var got, want any
				if err := json.Unmarshal(expected, &want); err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(out.Body.Bytes(), &got); err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("got %s; want %s", out.Body, expected)
				}
			})
		}
	}
}

func TestExecutorReportCredentialsAndRedirect(t *testing.T) {
	const token = "executor-read-test-token"
	for _, url := range []string{"http://executor.example.test", "http://10.0.0.10:8091", "https://executor.example.test"} {
		if _, err := NewExecutorReports(url, token, "EXECUTOR_READ_TOKEN"); err != nil {
			t.Fatalf("valid private endpoint rejected: %v", err)
		}
	}
	for _, tc := range []struct{ url, token string }{
		{"ftp://executor.example.test", token}, {"https://executor.example.test/path", token}, {"https://executor.example.test", "short"},
	} {
		if _, err := NewExecutorReports(tc.url, tc.token, "CUSTOM_EXECUTOR_READ_TOKEN"); err == nil {
			t.Fatalf("invalid private endpoint or credential accepted for %s", tc.url)
		} else if tc.token == "short" && !strings.Contains(err.Error(), "CUSTOM_EXECUTOR_READ_TOKEN") {
			t.Fatalf("token error does not name configured environment variable: %v", err)
		}
	}
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("followed a redirect from the configured Executor service")
	}))
	defer destination.Close()
	upstream := httptest.NewServer(http.RedirectHandler(destination.URL, 307))
	defer upstream.Close()
	reports, err := NewExecutorReports(upstream.URL, token, "EXECUTOR_READ_TOKEN")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reports.ListCollectionRuns(t.Context(), nil); err != ErrStorageUnavailable {
		t.Fatalf("redirect reported as %v", err)
	}
}
