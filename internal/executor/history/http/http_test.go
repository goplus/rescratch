package historyhttp

import (
	"database/sql"
	"net/http"
	"net/http/httptest"
	"testing"

	api "github.com/goplus/rescratch/api/executor"
	_ "github.com/lib/pq"
)

const historyTestToken = "history-schedule-token"

func testHistoryHandler(t *testing.T) http.Handler {
	t.Helper()
	db, err := sql.Open("postgres", "postgres://invalid")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	h, err := NewHandler(Service{DB: db}, historyTestToken, "history-reader-token")
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestNewHandlerValidationAndAuthorization(t *testing.T) {
	if _, err := NewHandler(Service{}, historyTestToken); err == nil {
		t.Fatal("accepted nil DB")
	}
	db, _ := sql.Open("postgres", "postgres://invalid")
	defer db.Close()
	for _, args := range [][]string{{"short"}, {historyTestToken, historyTestToken}, {historyTestToken, "short"}} {
		if _, err := NewHandler(Service{DB: db}, args[0], args[1:]...); err == nil {
			t.Errorf("accepted settings %v", args)
		}
	}
	h := testHistoryHandler(t)
	for _, tc := range []struct {
		method, token string
		want          int
	}{{http.MethodGet, "", 401}, {http.MethodPost, "history-reader-token", 403}, {http.MethodPost, historyTestToken, 405}} {
		r := httptest.NewRequest(tc.method, api.HistoryRunsPath, nil)
		if tc.token != "" {
			r.Header.Set("Authorization", "Bearer "+tc.token)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Errorf("%s %q = %d, want %d", tc.method, tc.token, w.Code, tc.want)
		}
	}
}

func TestHandlerMapsRoutesAndQueryErrors(t *testing.T) {
	h := testHistoryHandler(t)
	for _, path := range []string{
		api.HistoryRunsPath + "/not-a-uuid",
		api.HistoryRunsPath + "/not-a-uuid/results",
		api.HistoryRunsPath + "/not-a-uuid/request-stats",
		api.HistoryRunsPath + "/not-a-uuid/stage-stats",
	} {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer "+historyTestToken)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest {
			t.Errorf("GET %s = %d, want 400", path, w.Code)
		}
	}
	for _, path := range []string{api.HistoryRunsPath + "?limit=0", api.HistoryCollectionResultsPath + "?status=pending"} {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer "+historyTestToken)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 400 {
			t.Errorf("GET %s = %d", path, w.Code)
		}
	}
	for _, path := range []string{"/unknown", api.HistoryRunsPath + "/id/unknown", api.HistoryRunsPath + "/id/a/b"} {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.Header.Set("Authorization", "Bearer "+historyTestToken)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 404 {
			t.Errorf("GET %s = %d", path, w.Code)
		}
	}
}
