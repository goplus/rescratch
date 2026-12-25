package web

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"testing"
	"time"

	executorapi "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/executor/history/http"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestCollectionResultsThroughExecutor(t *testing.T) {
	const adminToken = "collection-admin-test-token"
	const readToken = "collection-read-test-token"
	const oldRun = "00000000-0000-0000-0000-000000000011"
	const newRun = "00000000-0000-0000-0000-000000000012"
	const repeatedProject int64 = 9007199254740993
	const from = "2026-12-06T08:00:00Z"
	const to = "2026-12-07T08:00:00Z"
	const tied = "2026-12-07T06:20:10.000123Z"

	db := testpostgres.New(t, "../../../migrations")
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`
		SET TIME ZONE 'Asia/Shanghai';
		INSERT INTO sync.collection_runs(run_id, config_path, configured_project_count, status, started_at, requested_rps, worker_count)
		VALUES ('00000000-0000-0000-0000-000000000011', 'sample', 4, 'succeeded', '2026-12-05T00:00:00Z', 1, 1),
		       ('00000000-0000-0000-0000-000000000012', 'sample', 5, 'running', '2026-12-07T00:00:00Z', 1, 1);
		INSERT INTO sync.collection_run_results(run_id, project_id, status, phase, attempt_count, finished_at, error_code)
		VALUES
		  ('00000000-0000-0000-0000-000000000011', 9007199254740993, 'failed', 'downloading', 3, '2026-12-07T06:20:10.000123Z', 'PROJECT_FILE_FORBIDDEN'),
		  ('00000000-0000-0000-0000-000000000012', 9007199254740993, 'failed', 'publishing', 2, '2026-12-07T06:20:10.000123Z', 'ARCHIVE_UNAVAILABLE'),
		  ('00000000-0000-0000-0000-000000000012', 42, 'failed', NULL, 1, '2026-12-07T06:20:10.000123Z', NULL),
		  ('00000000-0000-0000-0000-000000000011', 20, 'complete', 'publishing', 1, '2026-12-06T08:00:00Z', NULL),
		  ('00000000-0000-0000-0000-000000000011', 21, 'partial', 'publishing', 1, '2026-12-06T08:00:00.000001Z', NULL),
		  ('00000000-0000-0000-0000-000000000012', 22, 'inaccessible', 'checking', 1, '2026-12-07T07:00:00Z', NULL),
		  ('00000000-0000-0000-0000-000000000012', 23, 'failed', 'checking', 1, '2026-12-07T08:00:00Z', 'OUTSIDE'),
		  ('00000000-0000-0000-0000-000000000011', 24, 'failed', 'checking', 1, '2026-12-06T07:59:59.999999Z', 'OUTSIDE'),
		  ('00000000-0000-0000-0000-000000000012', 25, 'collecting', 'checking', 1, NULL, NULL);
		UPDATE sync.collection_run_results
		SET missing_asset_count = 1, missing_assets = '[{"md5ext":"11111111111111111111111111111111.wav","reason":"missing"}]'
		WHERE project_id = 21;
		UPDATE sync.collection_run_results SET error_code = 'PROJECT_NOT_FOUND' WHERE project_id = 22;
	`); err != nil {
		t.Fatal(err)
	}

	sync, err := historyhttp.NewHandler(historyhttp.Service{DB: db, MaxProjects: 10, Workers: 1, RPS: 1}, "collection-scheduler-test-token", readToken)
	if err != nil {
		t.Fatal(err)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+readToken {
			t.Error("missing Executor read credential")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		sync.ServeHTTP(w, r)
	}))
	t.Cleanup(upstream.Close)
	reports, err := NewExecutorReports(upstream.URL, readToken, "EXECUTOR_READ_TOKEN")
	if err != nil {
		t.Fatal(err)
	}
	reader, _ := historyFixture(t)
	auth := authorizerFunc(func(_ context.Context, token string) (bool, error) {
		switch token {
		case adminToken:
			return true, nil
		case "collection-viewer-test-token":
			return false, nil
		default:
			return false, ErrUnauthenticated
		}
	})
	handler, err := testHandler(reader, false, WithAdminAuthorizer(auth), WithExecutorReports(reports))
	if err != nil {
		t.Fatal(err)
	}

	const path = "/api/v1/admin/collection-results"
	request := func(method, path, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, nil)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	list := func(q url.Values) api.ListCollectionResultsResponse {
		t.Helper()
		w := request(http.MethodGet, path+"?"+q.Encode(), adminToken)
		var out api.ListCollectionResultsResponse
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &out) != nil {
			t.Fatalf("collection-results: %d %s", w.Code, w.Body)
		}
		if w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("collection-results metadata: %s, %+v", w.Header(), out)
		}
		return out
	}
	checkError := func(method, target, token string, status int, code string) {
		t.Helper()
		w := request(method, target, token)
		assertError(t, w, status, code)
	}
	checkError("GET", path, "", 401, "UNAUTHENTICATED")
	checkError("GET", path, "collection-viewer-test-token", 403, "PERMISSION_DENIED")
	checkError("POST", path, adminToken, 405, "METHOD_NOT_ALLOWED")
	checkError("GET", path+"?status=pending", adminToken, 400, "INVALID_ARGUMENT")
	checkError("GET", path+"?from=&from=", adminToken, 400, "INVALID_ARGUMENT")

	counts := executorapi.CollectionResultCounts{Complete: 1, Partial: 1, Inaccessible: 1, Failed: 3}
	q := url.Values{"from": {from}, "to": {to}, "status": {"failed"}, "limit": {"01"}}
	var got []string
	for i := range 3 {
		p := list(q)
		if p.From.Format(time.RFC3339) != from || p.To.Format(time.RFC3339) != to ||
			p.Counts != counts || p.Limit != 1 || len(p.Items) != 1 || (p.NextMarker != "") != (i < 2) {
			t.Fatalf("page %d: %+v", i, p)
		}
		item := p.Items[0]
		if item.FinishedAt.Format(time.RFC3339Nano) != tied || item.Status != "failed" {
			t.Fatalf("wrong time or status: %+v", item)
		}
		if item.RunID == oldRun && (item.ProjectID != repeatedProject || item.Phase == nil ||
			*item.Phase != "downloading" || item.AttemptCount != 3 || item.ErrorCode != "PROJECT_FILE_FORBIDDEN") {
			t.Fatalf("wrong old run failure: %+v", item)
		}
		if item.ProjectID == 42 && (item.Phase != nil || item.ErrorCode != "") {
			t.Fatalf("wrong nullable fields: %+v", item)
		}
		got = append(got, item.RunID+"/"+strconv.FormatInt(item.ProjectID, 10))
		if i == 0 {
			changed := url.Values{"marker": {p.NextMarker}, "status": {"partial"}}
			checkError("GET", path+"?"+changed.Encode(), adminToken, 400, "INVALID_MARKER")
		}
		q = url.Values{"marker": {p.NextMarker}, "limit": {"1"}}
	}
	want := []string{newRun + "/9007199254740993", newRun + "/42", oldRun + "/9007199254740993"}
	if !slices.Equal(got, want) {
		t.Fatalf("paged results: got %v, want %v", got, want)
	}
	unfiltered := list(url.Values{"from": {from}, "to": {to}})
	if unfiltered.Counts != counts || len(unfiltered.Items) != 6 {
		t.Fatalf("unfiltered: %+v", unfiltered)
	}
	for _, status := range []string{"partial", "inaccessible"} {
		filtered := list(url.Values{"from": {from}, "to": {to}, "status": {status}})
		if filtered.Counts != counts || len(filtered.Items) != 1 || filtered.Items[0].Status != status {
			t.Fatalf("filter %s: %+v", status, filtered)
		}
	}
	empty := list(url.Values{"from": {"2026-12-06T08:00:00.000000001Z"}, "to": {"2026-12-06T08:00:00.000001Z"}})
	if empty.Counts != (executorapi.CollectionResultCounts{}) || empty.Items == nil || len(empty.Items) != 0 || empty.NextMarker != "" {
		t.Fatalf("empty window: %+v", empty)
	}

	detail := request("GET", "/api/v1/admin/collection-runs/"+oldRun+"/results?status=failed", adminToken)
	var detailItems api.ListCollectionRunResultsResponse
	if detail.Code != 200 || json.Unmarshal(detail.Body.Bytes(), &detailItems) != nil || len(detailItems.Items) != 2 {
		t.Fatalf("old run link: %d %s", detail.Code, detail.Body)
	}

	upstream.Close()
	checkError("GET", path, adminToken, 503, "SERVICE_UNAVAILABLE")
}
