package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	api "github.com/goplus/rescratch/api/sync"
	synchttp "github.com/goplus/rescratch/internal/sync/http"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestScheduleRecordsFailuresAndLostAcknowledgement(t *testing.T) {
	const token = "test-schedule-write-token"
	const readToken = "test-schedule-read-token"
	t.Setenv("RESCRATCH_SCHEDULE_TOKEN", token)
	db := testpostgres.New(t, "../../migrations")
	handler, err := synchttp.NewHandler(synchttp.Service{DB: db, MaxProjects: 10, Workers: 1, RPS: 1}, token, readToken)
	if err != nil {
		t.Fatal(err)
	}
	var drop atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == api.RunsPath && drop.Swap(false) {
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, r)
			if response.Code != http.StatusAccepted {
				t.Errorf("expected the lost response to confirm a committed run, got %d", response.Code)
			}
			conn, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			_ = conn.Close()
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	list := func(q url.Values) api.SubmissionsPage {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, api.ScheduleSubmissionsPath+"?"+q.Encode(), nil)
		req.Header.Set("Authorization", "Bearer "+readToken)
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		var page api.SubmissionsPage
		if err := json.Unmarshal(res.Body.Bytes(), &page); res.Code != http.StatusOK || err != nil {
			t.Fatalf("submission list = %d %s (%v)", res.Code, res.Body, err)
		}
		return page
	}
	file := filepath.Join(t.TempDir(), "ids.txt")
	if err := os.WriteFile(file, []byte("1\n1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := schedule(server.URL, file, "", "bad-list"); err == nil {
		t.Fatal("bad list accepted")
	}
	bad := list(nil).Items[0]
	if bad.Status != api.SubmissionFailed || bad.RunID != nil || bad.ErrorCode == nil || *bad.ErrorCode != "INVALID_PROJECT_LIST" {
		t.Fatalf("bad submission: %+v", bad)
	}
	var runs int
	if err := db.QueryRow("SELECT count(*) FROM sync.collection_runs").Scan(&runs); err != nil || runs != 0 {
		t.Fatalf("bad list created a run: %d, %v", runs, err)
	}
	if err := os.WriteFile(file, []byte("1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	drop.Store(true)
	if err := schedule(server.URL, file, "", "replay"); err == nil {
		t.Fatal("lost acknowledgement returned success")
	}
	unknown := list(url.Values{"status": {"unknown"}}).Items[0]
	if unknown.ClientRequestID != "replay" || unknown.RunID != nil || unknown.AttemptCount != 1 {
		t.Fatalf("unknown submission: %+v", unknown)
	}
	var original string
	if err := db.QueryRow("SELECT run_id FROM sync.collection_runs WHERE client_request_id = 'replay'").Scan(&original); err != nil {
		t.Fatal(err)
	}
	if err := schedule(server.URL, file+".missing", "", "later"); err == nil {
		t.Fatal("missing list accepted")
	}
	if err := schedule(server.URL, file+".missing", "", "replay"); err == nil {
		t.Fatal("invalid retry returned success")
	}
	if page := list(url.Values{"status": {"unknown"}}); len(page.Items) != 1 || page.Items[0].AttemptCount != 2 {
		t.Fatalf("invalid retry erased the previous uncertain outcome: %+v", page)
	}
	if err := schedule(server.URL, file, "", "replay"); err != nil {
		t.Fatal(err)
	}
	latest := list(url.Values{"limit": {"1"}})
	if len(latest.Items) != 1 || latest.Items[0].ClientRequestID != "later" || latest.NextMarker == "" {
		t.Fatalf("retry reordered latest submission: %+v", latest)
	}
	accepted := list(url.Values{"marker": {latest.NextMarker}}).Items[0]
	if accepted.ClientRequestID != "replay" || accepted.Status != api.SubmissionAccepted || accepted.RunID == nil ||
		accepted.RunID.String() != original || accepted.AttemptCount != 3 || !accepted.StartedAt.Equal(unknown.StartedAt) ||
		!accepted.UpdatedAt.After(unknown.UpdatedAt) || accepted.ErrorCode != nil {
		t.Fatalf("accepted replay: %+v", accepted)
	}
	if err := schedule(server.URL, file+".missing", "", "replay"); err == nil {
		t.Fatal("invalid retry returned success")
	}
	if page := list(url.Values{"status": {"accepted"}}); len(page.Items) != 1 || page.Items[0].AttemptCount != 4 ||
		page.Items[0].RunID == nil || page.Items[0].RunID.String() != original {
		t.Fatalf("invalid retry erased the accepted run: %+v", page)
	}
	if err := db.QueryRow("SELECT count(*) FROM sync.collection_runs").Scan(&runs); err != nil || runs != 1 {
		t.Fatalf("replay created another run: %d, %v", runs, err)
	}
}
