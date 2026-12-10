package web

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	syncapi "github.com/goplus/rescratch/api/sync"
	synchttp "github.com/goplus/rescratch/internal/sync/http"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestScheduleSubmissionsThroughSync(t *testing.T) {
	const adminToken = "submission-admin-test-token"
	const writeToken = "submission-write-test-token"
	const readToken = "submission-read-test-token"
	const path = "/api/v1/admin/schedule/submissions"
	const runID = "00000000-0000-0000-0000-000000000074"
	const body = `{"clientRequestId":"second","action":"start"}`
	db := testpostgres.New(t, "../../../migrations")
	handler, err := synchttp.NewHandler(synchttp.Service{DB: db, MaxProjects: 3, Workers: 1, RPS: 1}, writeToken, readToken)
	if err != nil {
		t.Fatal(err)
	}
	private := httptest.NewServer(handler)
	defer private.Close()
	reports, err := NewSyncReports(private.URL, readToken, "SYNC_READ_TOKEN")
	if err != nil {
		t.Fatal(err)
	}
	auth, err := NewTokenAuthorizer(adminToken)
	if err != nil {
		t.Fatal(err)
	}
	reader := &failingReader{}
	public, err := testHandler(reader, false, WithAdminAuthorizer(auth), WithSyncReports(reports))
	if err != nil {
		t.Fatal(err)
	}
	do := func(h http.Handler, method, target, token, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		req.Header.Set("Content-Type", "application/json")
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		return res
	}
	assertError(t, do(public, "GET", path, "", ""), 401, "UNAUTHENTICATED")
	assertError(t, do(public, "POST", path, adminToken, body), 405, "METHOD_NOT_ALLOWED")
	assertError(t, do(handler, "POST", syncapi.ScheduleSubmissionsPath, readToken, body), 403, "PERMISSION_DENIED")
	const publicPath = "/api/v1/schedule/submissions"
	assertError(t, do(public, "POST", publicPath, "", body), 405, "METHOD_NOT_ALLOWED")
	assertError(t, do(public, "GET", path+"?status=other", adminToken, ""), 400, "INVALID_ARGUMENT")

	list := func(q url.Values) syncapi.SubmissionsPage {
		t.Helper()
		res := do(public, "GET", path+"?"+q.Encode(), adminToken, "")
		var page syncapi.SubmissionsPage
		if err := json.Unmarshal(res.Body.Bytes(), &page); res.Code != 200 || err != nil || page.Items == nil {
			t.Fatalf("submission list = %d %s (%v)", res.Code, res.Body, err)
		}
		return page
	}
	if page := list(nil); len(page.Items) != 0 {
		t.Fatalf("empty database returned items: %+v", page)
	}
	if _, err := db.Exec(`
		INSERT INTO sync.schedule_submissions(requested_by, client_request_id, status, attempt_count, started_at, updated_at, error_code)
		VALUES
		  ('scheduler', 'first', 'unknown', 1, '2026-12-07T15:00:00.000123Z', '2026-12-07T15:00:01Z', 'SYNC_OUTCOME_UNCONFIRMED'),
		  ('scheduler', 'second', 'unknown', 1, '2026-12-07T15:00:00.000123Z', '2026-12-07T15:00:01Z', 'SYNC_OUTCOME_UNCONFIRMED'),
		  ('scheduler', 'third', 'unknown', 1, '2026-12-07T15:00:00.000123Z', '2026-12-07T15:00:01Z', 'SYNC_OUTCOME_UNCONFIRMED'),
		  ('scheduler', 'outside', 'failed', 1, '2026-12-07T15:00:01Z', '2026-12-07T15:00:01Z', 'INVALID_PROJECT_LIST');
		INSERT INTO sync.collection_runs(run_id, requested_by, client_request_id, config_path, configured_project_count, status, started_at, requested_rps, worker_count)
		VALUES ('00000000-0000-0000-0000-000000000074', 'scheduler', 'second', 'sample', 1, 'running', '2026-12-07T15:00:00Z', 1, 1)`); err != nil {
		t.Fatal(err)
	}
	window := url.Values{"from": {"2026-12-07T15:00:00.000123Z"}, "to": {"2026-12-07T15:00:01Z"}, "limit": {"01"}}
	latest := list(window)
	window.Set("status", "unknown")
	unknown := list(window)
	if len(latest.Items) != 1 || latest.Items[0].ClientRequestID != "third" || latest.NextMarker == "" ||
		len(unknown.Items) != 1 || unknown.Items[0].ClientRequestID != "third" || unknown.NextMarker == "" {
		t.Fatalf("unexpected first pages: %+v, %+v", latest, unknown)
	}
	assertError(t, do(public, "GET", path+"?"+url.Values{"marker": {unknown.NextMarker}, "status": {"failed"}}.Encode(), adminToken, ""), 400, "INVALID_MARKER")
	for _, update := range []string{
		body,
		`{"clientRequestId":"second","action":"send","attempt":2}`,
		`{"clientRequestId":"second","action":"finish","attempt":2,"status":"accepted","runId":"` + runID + `"}`,
	} {
		if res := do(handler, "POST", syncapi.ScheduleSubmissionsPath, writeToken, update); res.Code != 200 {
			t.Fatalf("submission update = %d %s", res.Code, res.Body)
		}
	}
	assertError(t, do(handler, "POST", syncapi.ScheduleSubmissionsPath, writeToken,
		`{"clientRequestId":"second","action":"finish","attempt":1,"status":"failed","errorCode":"RUN_ACTIVE"}`), 409, "SUBMISSION_ATTEMPT_MISMATCH")
	page := list(url.Values{"marker": {latest.NextMarker}, "limit": {"2"}})
	if len(page.Items) != 2 || page.Items[0].ClientRequestID != "second" || page.Items[1].ClientRequestID != "first" ||
		page.Items[0].Status != syncapi.SubmissionAccepted || page.Items[0].AttemptCount != 2 || page.NextMarker != "" || !page.To.Equal(latest.To) {
		t.Fatalf("unfiltered retry moved a row or changed the window: %+v", page)
	}
	page = list(url.Values{"marker": {unknown.NextMarker}})
	if len(page.Items) != 1 || page.Items[0].ClientRequestID != "first" || page.NextMarker != "" {
		t.Fatalf("unknown filter retained an accepted row: %+v", page)
	}

	resPublic := do(public, "GET", publicPath+"?status=accepted&limit=1", "", "")
	var publicPage struct {
		Items []map[string]json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(resPublic.Body.Bytes(), &publicPage); resPublic.Code != 200 || err != nil ||
		len(publicPage.Items) != 1 || string(publicPage.Items[0]["runId"]) != `"`+runID+`"` ||
		string(publicPage.Items[0]["status"]) != `"accepted"` || publicPage.Items[0]["clientRequestId"] != nil {
		t.Fatalf("public submission list = %d %s (%v)", resPublic.Code, resPublic.Body, err)
	}
	if _, err := db.Exec(`UPDATE sync.schedule_submissions SET error_code = 'UNAUTHENTICATED'
		WHERE client_request_id = 'outside'`); err != nil {
		t.Fatal(err)
	}
	failed := url.Values{"status": {"failed"}}
	if page := list(failed); len(page.Items) != 1 || page.Items[0].ErrorCode == nil || *page.Items[0].ErrorCode != "UNAUTHENTICATED" {
		t.Fatalf("admin diagnostics = %+v", page)
	}
	resPublic = do(public, "GET", publicPath+"?"+failed.Encode(), "", "")
	if err := json.Unmarshal(resPublic.Body.Bytes(), &publicPage); resPublic.Code != 200 || err != nil ||
		len(publicPage.Items) != 1 || string(publicPage.Items[0]["errorCode"]) != `"SUBMISSION_ERROR"` {
		t.Fatalf("public diagnostics = %d %s (%v)", resPublic.Code, resPublic.Body, err)
	}

	for _, id := range []string{"interrupted", "unconfirmed"} {
		res := do(handler, "POST", syncapi.ScheduleSubmissionsPath, writeToken,
			`{"clientRequestId":"`+id+`","action":"start"}`)
		if res.Code != 200 {
			t.Fatalf("register %s = %d %s", id, res.Code, res.Body)
		}
	}
	res := do(handler, "POST", syncapi.ScheduleSubmissionsPath, writeToken,
		`{"clientRequestId":"unconfirmed","action":"send","attempt":1}`)
	if res.Code != 200 {
		t.Fatalf("mark sent = %d %s", res.Code, res.Body)
	}
	if _, err := db.Exec(`UPDATE sync.schedule_submissions
		SET deadline_at = statement_timestamp() - interval '1 second' WHERE status = 'submitting'`); err != nil {
		t.Fatal(err)
	}
	for _, want := range []struct {
		id, code string
		status   syncapi.SubmissionStatus
	}{
		{"interrupted", "SCHEDULE_INTERRUPTED", syncapi.SubmissionFailed},
		{"unconfirmed", "SYNC_OUTCOME_UNCONFIRMED", syncapi.SubmissionUnknown},
	} {
		page := list(url.Values{"status": {string(want.status)}, "limit": {"1"}})
		if len(page.Items) != 1 || page.Items[0].ClientRequestID != want.id || page.Items[0].Status != want.status ||
			page.Items[0].RunID != nil || page.Items[0].ErrorCode == nil || *page.Items[0].ErrorCode != want.code {
			t.Fatalf("expired %s = %+v", want.id, page)
		}
	}
	assertError(t, do(handler, "POST", syncapi.ScheduleSubmissionsPath, writeToken,
		`{"clientRequestId":"interrupted","action":"send","attempt":1}`), 409, "SUBMISSION_ATTEMPT_MISMATCH")

	private.Close()
	assertError(t, do(public, "GET", path, adminToken, ""), 503, "SERVICE_UNAVAILABLE")
	assertError(t, do(public, "GET", publicPath, "", ""), 503, "SERVICE_UNAVAILABLE")
}
