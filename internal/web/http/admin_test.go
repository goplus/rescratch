package web

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	executorapi "github.com/goplus/rescratch/api/executor"
)

type authorizerFunc func(context.Context, string) (bool, error)

func (f authorizerFunc) Authorize(ctx context.Context, token string) (bool, error) {
	return f(ctx, token)
}

func TestAdminAuthenticationAndParameterBoundary(t *testing.T) {
	reader, _ := historyFixture(t)
	auth, err := NewTokenAuthorizer("test-admin-secret")
	if err != nil {
		t.Fatal(err)
	}
	h, err := testHandler(reader, false, WithAdminAuthorizer(auth))
	if err != nil {
		t.Fatal(err)
	}
	for _, header := range []string{"", "Basic test-admin-secret", "Bearer wrong", "Bearer ", "Bearer test-admin-secret extra", "Bearer test-admin-secret\t"} {
		r := httptest.NewRequest("GET", "/api/v1/admin/collection-runs?runId=invalid", nil)
		if header != "" {
			r.Header.Set("Authorization", header)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assertError(t, w, 401, "UNAUTHENTICATED")
		if w.Header().Get("WWW-Authenticate") != "Bearer" || strings.Contains(w.Body.String(), "secret") {
			t.Fatal("authentication response missing challenge or leaked token")
		}
	}
	for _, tc := range []struct {
		method, path string
		status       int
		code         string
	}{
		{"GET", "/api/v1/admin/collection-runs", 503, "SERVICE_UNAVAILABLE"},
		{"GET", "/api/v1/admin/collection-runs?limit=0", 400, "INVALID_ARGUMENT"},
		{"GET", "/api/v1/admin/collection-runs?limit=201", 400, "INVALID_ARGUMENT"},
		{"GET", "/api/v1/admin/collection-runs?limit=", 400, "INVALID_ARGUMENT"},
		{"GET", "/api/v1/admin/collection-runs?marker=e30", 400, "INVALID_MARKER"},
		{"GET", "/api/v1/admin/collection-runs/invalid", 400, "INVALID_ARGUMENT"},
		{"GET", "/api/v1/admin/collection-runs/00000000-0000-0000-0000-000000000000", 400, "INVALID_ARGUMENT"},
		{"GET", "/api/v1/admin/collection-runs/" + run1 + "/results?status=ok", 400, "INVALID_ARGUMENT"},
		{"GET", "/api/v1/admin/collection-runs/" + run1 + "/request-stats?token=secret", 400, "INVALID_ARGUMENT"},
		{"POST", "/api/v1/admin/collection-runs", 405, "METHOD_NOT_ALLOWED"},
	} {
		r := httptest.NewRequest(tc.method, tc.path, nil)
		r.Header.Set("Authorization", "Bearer test-admin-secret")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assertError(t, w, tc.status, tc.code)
	}
	for _, tc := range []struct {
		auth   AdminAuthorizer
		status int
		code   string
	}{
		{nil, 401, "UNAUTHENTICATED"},
		{authorizerFunc(func(context.Context, string) (bool, error) { return false, nil }), 403, "PERMISSION_DENIED"},
		{authorizerFunc(func(context.Context, string) (bool, error) { return false, errors.New("internal secret") }), 500, "INTERNAL_ERROR"},
	} {
		h, _ := testHandler(reader, false, WithAdminAuthorizer(tc.auth))
		r := httptest.NewRequest("GET", "/api/v1/admin/collection-runs", nil)
		r.Header.Set("Authorization", "Bearer x")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assertError(t, w, tc.status, tc.code)
	}
	content, _ := newHandler(testPorts(reader, nil), false, true)
	assertError(t, request(t, content, "GET", "/api/v1/admin/collection-runs"), 404, "ROUTE_NOT_FOUND")
}

func TestAdminTokenLengthLimits(t *testing.T) {
	for _, length := range []int{0, 1, adminTokenMinBytes - 1, adminTokenMaxBytes + 1} {
		if _, err := NewTokenAuthorizer(strings.Repeat("x", length)); err == nil {
			t.Fatalf("invalid token length accepted: %d", length)
		}
	}
	for _, length := range []int{adminTokenMinBytes, adminTokenMaxBytes} {
		token := strings.Repeat("x", length)
		auth, err := NewTokenAuthorizer(token)
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := auth.Authorize(context.Background(), token); err != nil || !ok {
			t.Fatal("boundary-length token rejected")
		}
		reader, _ := historyFixture(t)
		h, err := testHandler(reader, false, WithAdminAuthorizer(auth))
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest("GET", "/api/v1/admin/collection-runs", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assertError(t, w, 503, "SERVICE_UNAVAILABLE")
	}
}

func TestExecutorReportsProxyAndOutage(t *testing.T) {
	reader, _ := historyFixture(t)
	auth, _ := NewTokenAuthorizer("public-admin-token")
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != executorapi.HistoryRunsPath+"/"+run1+"/results" || r.URL.Query().Get("status") != "partial" || r.Header.Get("Authorization") != "Bearer private-read-token" {
			t.Errorf("unexpected report request %s %s", r.Method, r.URL)
			w.WriteHeader(400)
			return
		}
		switch r.URL.Query().Get("limit") {
		case "2":
			writeJSON(w, 400, executorapi.ErrorResponse{Code: "INVALID_ARGUMENT"})
		case "3":
			writeJSON(w, 400, executorapi.ErrorResponse{Code: "INVALID_MARKER"})
		case "4":
			writeJSON(w, 401, executorapi.ErrorResponse{Code: "UNAUTHENTICATED"})
		default:
			io.WriteString(w, `{"items":[{"projectId":42,"status":"partial","phase":"publishing","privateValue":"redacted"}],"limit":1,"nextMarker":"next"}`)
		}
	}))
	defer upstream.Close()
	reports, err := NewExecutorReports(upstream.URL, "private-read-token", "EXECUTOR_READ_TOKEN")
	if err != nil {
		t.Fatal(err)
	}
	h, err := testHandler(reader, false, WithAdminAuthorizer(auth), WithExecutorReports(reports))
	if err != nil {
		t.Fatal(err)
	}
	get := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer public-admin-token")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	path := "/api/v1/admin/collection-runs/" + run1 + "/results?status=partial&limit="
	w := get(path + "1")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"projectId":42`) || !strings.Contains(w.Body.String(), `"phase":"publishing"`) || !strings.Contains(w.Body.String(), `"nextMarker":"next"`) || strings.Contains(w.Body.String(), "privateValue") {
		t.Fatalf("proxied result %d %s", w.Code, w.Body)
	}
	assertError(t, get(path+"0"), 400, "INVALID_ARGUMENT")
	assertError(t, get(path+"2"), 400, "INVALID_ARGUMENT")
	assertError(t, get(path+"3"), 400, "INVALID_MARKER")
	assertError(t, get(path+"4"), 503, "SERVICE_UNAVAILABLE")
	upstream.Close()
	assertError(t, get(path+"1"), 503, "SERVICE_UNAVAILABLE")
	if w := get("/health/ready"); w.Code != 200 {
		t.Fatalf("readiness depends on Executor: %d %s", w.Code, w.Body)
	}
}

func TestPublicCollectionStatus(t *testing.T) {
	const publicRuns = "/api/v1/collection-runs"
	detail := publicRuns + "/" + run1
	reader, _ := historyFixture(t)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer private-read-token" {
			t.Error("missing Executor read credential")
		}
		const summary = `{"runId":"` + run1 + `","status":"running","configSha256":"internal","controlEvents":[]}`
		switch r.URL.Path {
		case executorapi.HistoryRunsPath:
			io.WriteString(w, `{"items":[`+summary+`],"limit":1}`)
		case executorapi.HistoryRunsPath + "/" + run1:
			io.WriteString(w, summary)
		case executorapi.HistoryRunsPath + "/" + run1 + "/results":
			if r.URL.Query().Get("status") != "failed" {
				t.Error("public results must request failures")
			}
			io.WriteString(w, `{"items":[{"projectId":42,"status":"failed","receipt":{"commitId":"internal"}}],"limit":1}`)
		case executorapi.HistoryCollectionResultsPath:
			if r.URL.Query().Get("status") != "failed" {
				t.Error("public recent results must request failures")
			}
			io.WriteString(w, `{"items":[{"projectId":42,"status":"failed"}],"limit":1}`)
		default:
			t.Errorf("unexpected Executor request: %s", r.URL)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	reports, err := NewExecutorReports(upstream.URL, "private-read-token", "EXECUTOR_READ_TOKEN")
	if err != nil {
		t.Fatal(err)
	}
	auth, err := NewTokenAuthorizer("public-admin-token")
	if err != nil {
		t.Fatal(err)
	}
	h, err := testHandler(reader, false, WithExecutorReports(reports), WithAdminAuthorizer(auth))
	if err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ path, want string }{
		{publicRuns + "?limit=1", `"status":"running"`},
		{detail, `"status":"running"`},
		{detail + "/results", `"projectId":42`},
		{"/api/v1/collection-results", `"projectId":42`},
	} {
		w := request(t, h, "GET", tt.path)
		body := w.Body.String()
		if w.Code != 200 || !strings.Contains(body, tt.want) || strings.Contains(body, "internal") || strings.Contains(body, "controlEvents") {
			t.Errorf("GET %s: %d %s", tt.path, w.Code, body)
		}
	}
	assertError(t, request(t, h, "GET", detail+"/results?status=complete"), 400, "INVALID_ARGUMENT")
	assertError(t, request(t, h, "GET", "/api/v1/collection-results?status=complete"), 400, "INVALID_ARGUMENT")
	assertError(t, request(t, h, "GET", detail+"/request-stats"), 404, "ROUTE_NOT_FOUND")
	assertError(t, request(t, h, "GET", "/api/v1/admin/collection-runs/"+run1+"/request-stats"), 401, "UNAUTHENTICATED")
}

const run1 = "00000000-0000-0000-0000-000000000001"
