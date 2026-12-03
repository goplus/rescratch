package webserver

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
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
	h, err := NewHandler(reader, false, WithAdminAuthorizer(auth))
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
		{authorizerFunc(func(context.Context, string) (bool, error) { return false, errors.New("internal secret") }), 503, "SERVICE_UNAVAILABLE"},
	} {
		h, _ := NewHandler(reader, false, WithAdminAuthorizer(tc.auth))
		r := httptest.NewRequest("GET", "/api/v1/admin/collection-runs", nil)
		r.Header.Set("Authorization", "Bearer x")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assertError(t, w, tc.status, tc.code)
	}
	content, _ := NewContentHandler(reader, false, nil)
	assertError(t, request(t, content, "GET", "/api/v1/admin/collection-runs"), 404, "ROUTE_NOT_FOUND")
}

func TestPostgreSQLAdminHTTPPagination(t *testing.T) {
	reader, _, _ := stage3Database(t)
	auth, _ := NewTokenAuthorizer("audit-token")
	h, err := NewHandler(reader, false, WithAdminAuthorizer(auth))
	if err != nil {
		t.Fatal(err)
	}
	get := func(path string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer audit-token")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	w := get("/api/v1/admin/collection-runs?limit=1")
	var first struct {
		Items []struct {
			RunID string `json:"runId"`
		} `json:"items"`
		NextMarker string `json:"nextMarker"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &first) != nil || len(first.Items) != 1 || first.Items[0].RunID != run4 || first.NextMarker == "" {
		t.Fatalf("run HTTP pagination failed: %s", w.Body.String())
	}
	w = get("/api/v1/admin/collection-runs?limit=1&marker=" + first.NextMarker)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "00000000-0000-0000-0000-000000000003") {
		t.Fatal("run continuation failed")
	}
	w = get("/api/v1/admin/collection-runs/" + run1 + "/results?limit=1&status=partial")
	var result struct {
		NextMarker string `json:"nextMarker"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || !strings.Contains(w.Body.String(), `"missingAssetCount":1`) {
		t.Fatalf("result filter failed: %s", w.Body.String())
	}
	w = get("/api/v1/admin/collection-runs/" + run1 + "/results?limit=1")
	if json.Unmarshal(w.Body.Bytes(), &result) != nil || result.NextMarker == "" {
		t.Fatal("result cursor missing")
	}
	assertError(t, get("/api/v1/admin/collection-runs/"+run1+"/results?status=failed&marker="+result.NextMarker), 400, "INVALID_MARKER")
	assertError(t, get("/api/v1/admin/collection-runs/"+run4+"/results?marker="+result.NextMarker), 400, "INVALID_MARKER")
	assertError(t, get("/api/v1/admin/collection-runs?marker="+result.NextMarker), 400, "INVALID_MARKER")
	w = get("/api/v1/admin/collection-runs/" + run1 + "/request-stats")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"firstByteP50Ms":null`) || strings.Contains(w.Body.String(), "internal target") {
		t.Fatalf("stats null or privacy mismatch: %s", w.Body.String())
	}
	w = get("/api/v1/admin/collection-runs/" + run1)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"previousRps":4`) || strings.Contains(w.Body.String(), "previous_rps") {
		t.Fatal("control event naming mismatch")
	}
}
