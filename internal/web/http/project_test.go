package web

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	api "github.com/goplus/rescratch/api/web"
)

func fixtureHandler(t *testing.T) http.Handler {
	t.Helper()
	reader, err := LoadFixture("../../../testdata/web/projects.json")
	if err != nil {
		t.Fatal(err)
	}
	handler, err := testHandler(reader, true)
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

func request(t *testing.T, handler http.Handler, method, path string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(method, path, nil))
	if w.Header().Get("X-Request-ID") == "" || w.Header().Get("Content-Type") != "application/json; charset=utf-8" {
		t.Fatal("missing response metadata")
	}
	return w
}

func TestProjectListAndPagination(t *testing.T) {
	h := fixtureHandler(t)
	var first api.ListProjectsResponse
	w := request(t, h, "GET", "/api/v1/projects?limit=1&status=active&q=%20GAME%20")
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &first) != nil || len(first.Items) != 1 || first.Items[0].ProjectID != 100 || first.NextMarker == "" {
		t.Fatalf("unexpected first page: %d %s", w.Code, w.Body.String())
	}
	if first.Items[0].VersionCount != 2 || !first.Items[0].CurrentVersion.Complete {
		t.Fatal("content version count or completeness was lost")
	}
	var second api.ListProjectsResponse
	w = request(t, h, "GET", "/api/v1/projects?limit=1&status=active&q=GAME&marker="+url.QueryEscape(first.NextMarker))
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &second) != nil || len(second.Items) != 1 || second.Items[0].ProjectID != 200 || second.NextMarker != "" || second.Items[0].CurrentVersion.Complete {
		t.Fatalf("unexpected second page: %d %s", w.Code, w.Body.String())
	}
	for _, suffix := range []string{"?status=gone&q=GAME", "?q=other"} {
		w := request(t, h, "GET", "/api/v1/projects"+suffix)
		if w.Code != 200 || !strings.Contains(w.Body.String(), `"items":[]`) || strings.Contains(w.Body.String(), "nextMarker") {
			t.Fatalf("empty page is not an array: %s", w.Body.String())
		}
	}
	w = request(t, h, "GET", "/api/v1/projects?q=300")
	var byID api.ListProjectsResponse
	if json.Unmarshal(w.Body.Bytes(), &byID) != nil || len(byID.Items) != 1 || byID.Items[0].ProjectID != 300 {
		t.Fatal("numeric ID matching failed")
	}
	w = request(t, h, "GET", "/api/v1/projects")
	var defaults api.ListProjectsResponse
	if json.Unmarshal(w.Body.Bytes(), &defaults) != nil || defaults.Limit != 50 || len(defaults.Items) != 4 {
		t.Fatal("default pagination failed")
	}
	// 游标属于相同过滤条件，不能在不同过滤列表之间复用。
	assertError(t, request(t, h, "GET", "/api/v1/projects?marker="+first.NextMarker), 400, "INVALID_MARKER")
	if w.Header().Get("X-Rescratch-Data-Source") != "fixture" {
		t.Fatal("fixture mode must be explicit in HTTP responses")
	}
}

func TestProjectDetailsAndUnknownMetrics(t *testing.T) {
	h := fixtureHandler(t)
	w := request(t, h, "GET", "/api/v1/projects/100")
	var result api.ProjectResponse
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || result.Metrics == nil || result.Metrics.Views == nil || *result.Metrics.Views != 0 || result.Metrics.Comments != nil {
		t.Fatalf("zero and unknown metrics differ: %s", w.Body.String())
	}
	if strings.Contains(w.Body.String(), `"comments"`) || strings.Contains(w.Body.String(), "project_token") || strings.Contains(w.Body.String(), "object_key") {
		t.Fatal("unknown or internal fields leaked")
	}
	for _, id := range []string{"300", "400"} {
		w := request(t, h, "GET", "/api/v1/projects/"+id)
		if w.Code != 200 || strings.Contains(w.Body.String(), "currentVersion") || strings.Contains(w.Body.String(), `"metrics"`) {
			t.Fatalf("metadata-only/gone projects must remain readable: %s", w.Body.String())
		}
	}
	assertError(t, request(t, h, "GET", "/api/v1/projects/999"), 404, "PROJECT_NOT_FOUND")
}

func TestInvalidRequests(t *testing.T) {
	h := fixtureHandler(t)
	for name, path := range map[string]string{
		"zero limit":        "/api/v1/projects?limit=0",
		"too large":         "/api/v1/projects?limit=201",
		"empty limit":       "/api/v1/projects?limit=",
		"decimal":           "/api/v1/projects?limit=1.1",
		"duplicate limit":   "/api/v1/projects?limit=1&limit=2",
		"bad status":        "/api/v1/projects?status=partial",
		"unknown parameter": "/api/v1/projects?sort=title",
		"malformed query":   "/api/v1/projects?q=%xx",
		"too long query":    "/api/v1/projects?q=" + strings.Repeat("a", 513),
		"zero id":           "/api/v1/projects/0",
		"negative id":       "/api/v1/projects/-1",
		"signed id":         "/api/v1/projects/+1",
		"overflow id":       "/api/v1/projects/9223372036854775808",
		"invalid id":        "/api/v1/projects/abc",
		"detail query":      "/api/v1/projects/100?status=active",
	} {
		t.Run(name, func(t *testing.T) { assertError(t, request(t, h, "GET", path), 400, "INVALID_ARGUMENT") })
	}
	for _, marker := range []string{"not-base64!", "e30", strings.Repeat("a", 4100)} {
		assertError(t, request(t, h, "GET", "/api/v1/projects?marker="+marker), 400, "INVALID_MARKER")
	}
	assertError(t, request(t, h, "POST", "/api/v1/projects"), 405, "METHOD_NOT_ALLOWED")
	assertError(t, request(t, h, "GET", "/api/v1/projects/100/raw"), 404, "ROUTE_NOT_FOUND")
}

type failingReader struct{}

func (*failingReader) ListProjects(context.Context, ProjectFilter) ([]api.ProjectListItemResponse, error) {
	return nil, errors.New("database password=do-not-expose")
}
func (*failingReader) GetProject(context.Context, int64) (api.ProjectResponse, error) {
	return api.ProjectResponse{}, errors.New("database password=do-not-expose")
}
func (*failingReader) Check(context.Context) error { return errors.New("not ready") }

func TestUnavailableAndHealth(t *testing.T) {
	h, err := testHandler(&failingReader{}, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		path   string
		status int
		code   string
	}{
		{"/api/v1/projects", 500, "INTERNAL_ERROR"},
		{"/api/v1/projects/100", 500, "INTERNAL_ERROR"},
		{"/health/ready", 503, "SERVICE_UNAVAILABLE"},
	} {
		w := request(t, h, "GET", tc.path)
		assertError(t, w, tc.status, tc.code)
		if strings.Contains(w.Body.String(), "password") || strings.Contains(w.Body.String(), "do-not-expose") {
			t.Fatal("internal error leaked")
		}
	}
	if w := request(t, h, "GET", "/health/live"); w.Code != 200 {
		t.Fatal("liveness should not depend on database")
	}
	if w := request(t, fixtureHandler(t), "GET", "/health/ready"); w.Code != 200 {
		t.Fatal("explicit fixture reader is ready")
	}
	var missing *failingReader
	if _, err := testHandler(missing, false); err == nil {
		t.Fatal("typed nil dependency was accepted")
	}
	if _, err := testHandler(nil, false); err == nil {
		t.Fatal("nil dependency was accepted")
	}
}

func assertError(t *testing.T, response *httptest.ResponseRecorder, status int, code string) {
	t.Helper()
	var result api.APIErrorResponse
	if response.Code != status || json.Unmarshal(response.Body.Bytes(), &result) != nil || result.Code != code || result.RequestID != response.Header().Get("X-Request-ID") {
		t.Fatalf("expected %d %s, got %d %s", status, code, response.Code, response.Body.String())
	}
}

func TestFilteredObservedCursor(t *testing.T) {
	h := fixtureHandler(t)
	readPage := func(query string) api.ListProjectsResponse {
		t.Helper()
		w := request(t, h, "GET", "/api/v1/projects?"+query)
		var page api.ListProjectsResponse
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil {
			t.Fatal(w.Body.String())
		}
		return page
	}
	const query = "source=unarchived&sort=observed&limit=1"
	first := readPage(query)
	if len(first.Items) != 1 || first.Items[0].ProjectID != 300 || first.NextMarker == "" {
		t.Fatal(first)
	}
	next := readPage(query + "&marker=" + first.NextMarker)
	if len(next.Items) != 1 || next.Items[0].ProjectID != 400 || next.NextMarker != "" {
		t.Fatal(next)
	}
	assertError(t, request(t, h, "GET", "/api/v1/projects?source=complete&sort=observed&marker="+first.NextMarker), 400, "INVALID_MARKER")
	old := "eyJ2IjoxLCJhZnRlcklkIjoxMDAsInEiOiIiLCJzdGF0dXMiOiIifQ"
	legacy := readPage("source=unarchived&marker=" + old)
	if len(legacy.Items) != 2 || legacy.Items[0].ProjectID != 300 {
		t.Fatal(legacy)
	}
}
