package archive

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestRepoIDLegacyResponse(t *testing.T) {
	for _, tc := range []struct{ body, want string }{
		{`{"projectId":1,"repoId":"from-server","exists":true,"currentVersion":null,"headCommitId":null}`, "from-server"},
		{`{"projectId":2,"repoId":"wrong"}`, ""},
		{`{"projectId":1}`, ""},
	} {
		c := Client{Repository: RepositoryClient{
			BaseURL: "http://localhost", Token: "test",
			Client: &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method != "GET" || r.URL.RequestURI() != "/internal/v1/catalog/projects/1/sync-state?view=repo" {
					t.Fatal(r.Method, r.URL)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})},
		}}
		got, err := c.RepoID(t.Context(), 1)
		if got != tc.want || (err != nil) != (tc.want == "") {
			t.Errorf("%s: got %q, %v", tc.body, got, err)
		}
	}
}

func TestPublishClassifiesFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   io.Reader
		kind   Kind
		code   string
	}{
		{"unauthenticated", 401, strings.NewReader("{}"), Authentication, "UNAUTHENTICATED"},
		{"forbidden", 403, strings.NewReader("{}"), Permission, "PERMISSION_DENIED"},
		{"invalid request", 400, strings.NewReader(`{"code":"INVALID_ARGUMENT"}`), Conflict, "INVALID_ARGUMENT"},
		{"missing", 404, strings.NewReader(`{"code":"NOT_FOUND"}`), Conflict, "NOT_FOUND"},
		{"conflicting head", 409, strings.NewReader(`{"code":"REF_CONFLICT"}`), Conflict, "REF_CONFLICT"},
		{"missing objects", 409, strings.NewReader(`{"code":"OBJECT_REQUIRED"}`), Conflict, "OBJECT_REQUIRED"},
		{"invalid request with missing object code", 400, strings.NewReader(`{"code":"OBJECT_REQUIRED"}`), Conflict, "OBJECT_REQUIRED"},
		{"not found with missing object code", 404, strings.NewReader(`{"code":"OBJECT_REQUIRED"}`), Conflict, "OBJECT_REQUIRED"},
		{"throttled", 429, strings.NewReader("{}"), Transient, ""},
		{"unavailable", 503, strings.NewReader("{}"), Transient, ""},
		{"connection lost", 0, nil, Transient, "CONNECTION_ERROR"},
		{"transport timeout", 0, nil, Transient, "TIMEOUT"},
		{"incomplete body", 200, iotest.ErrReader(io.ErrUnexpectedEOF), Transient, ""},
		{"malformed receipt", 201, strings.NewReader("{"), Transient, "INVALID_RESPONSE"},
		{"oversized receipt", 201, strings.NewReader(strings.Repeat(" ", (16<<20)+1)), Transient, "INVALID_RESPONSE"},
		{"unknown status", 422, strings.NewReader(`{"code":"REF_CONFLICT"}`), "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := Client{Repository: RepositoryClient{
				BaseURL: "https://git.example", Token: "test",
				Client: &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
					if tc.name == "transport timeout" {
						return nil, context.DeadlineExceeded
					}
					if tc.status == 0 {
						return nil, io.ErrUnexpectedEOF
					}
					return &http.Response{StatusCode: tc.status, Body: io.NopCloser(tc.body)}, nil
				})},
			}}
			_, err := c.Publish(t.Context(), 1, "fixed-key", []byte("{}"))
			wantRepair := tc.status == 409 && tc.code == "OBJECT_REQUIRED"
			if NeedsObjects(err) != wantRepair {
				t.Fatalf("repair objects = %v, want %v", NeedsObjects(err), wantRepair)
			}
			if tc.kind == "" {
				var response *ResponseError
				var classified *Error
				if !errors.As(err, &response) || response.Status != tc.status || errors.As(err, &classified) {
					t.Fatalf("unknown status should preserve the response and leave publication pending: %v", err)
				}
			} else if !errors.Is(err, tc.kind) || Code(err) != tc.code {
				t.Fatalf("got %v (%q), want %v (%q)", err, Code(err), tc.kind, tc.code)
			}
		})
	}
}

func TestStateIdentifiesRequestedProject(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		invalid    bool
	}{
		{"catalog repository", `{"projectId":42,"repoId":"catalog-chosen","exists":true,"headCommitId":"fixed"}`, false},
		{"different project", `{"projectId":9,"repoId":"catalog-chosen","exists":true}`, true},
		{"missing repository", `{"projectId":42,"exists":false}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := Client{Repository: RepositoryClient{
				BaseURL: "https://git.example",
				Token:   "test",
				Client: &http.Client{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
					if req.Method != http.MethodGet || req.URL.Path != "/internal/v1/catalog/projects/42/sync-state" {
						t.Fatalf("unexpected request: %s %s", req.Method, req.URL)
					}
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
				})},
			}}
			state, err := c.State(t.Context(), 42)
			if tc.invalid {
				if !errors.Is(err, Transient) {
					t.Fatalf("mismatched identity accepted: %+v %v", state, err)
				}
				return
			}
			if err != nil || state.ProjectID != 42 || state.RepoID != "catalog-chosen" || !state.Exists || state.Head == nil || *state.Head != "fixed" {
				t.Fatalf("state = %+v, %v", state, err)
			}
		})
	}
}
