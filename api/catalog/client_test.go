package catalog

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/goplus/rescratch/api/archiveerr"
	"github.com/goplus/rescratch/api/repository"
)

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPublishClassifiesFailures(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   io.Reader
		kind   archiveerr.Kind
		code   string
	}{
		{"unauthenticated", 401, strings.NewReader("{}"), archiveerr.Authentication, "UNAUTHENTICATED"},
		{"forbidden", 403, strings.NewReader("{}"), archiveerr.Permission, "PERMISSION_DENIED"},
		{"invalid request", 400, strings.NewReader(`{"code":"INVALID_ARGUMENT"}`), archiveerr.Conflict, "INVALID_ARGUMENT"},
		{"missing", 404, strings.NewReader(`{"code":"NOT_FOUND"}`), archiveerr.Conflict, "NOT_FOUND"},
		{"conflicting head", 409, strings.NewReader(`{"code":"REF_CONFLICT"}`), archiveerr.Conflict, "REF_CONFLICT"},
		{"missing objects", 409, strings.NewReader(`{"code":"OBJECT_REQUIRED"}`), archiveerr.Conflict, "OBJECT_REQUIRED"},
		{"invalid request with missing object code", 400, strings.NewReader(`{"code":"OBJECT_REQUIRED"}`), archiveerr.Conflict, "OBJECT_REQUIRED"},
		{"not found with missing object code", 404, strings.NewReader(`{"code":"OBJECT_REQUIRED"}`), archiveerr.Conflict, "OBJECT_REQUIRED"},
		{"throttled", 429, strings.NewReader("{}"), archiveerr.Transient, ""},
		{"unavailable", 503, strings.NewReader("{}"), archiveerr.Transient, ""},
		{"connection lost", 0, nil, archiveerr.Transient, "CONNECTION_ERROR"},
		{"transport timeout", 0, nil, archiveerr.Transient, "TIMEOUT"},
		{"incomplete body", 200, iotest.ErrReader(io.ErrUnexpectedEOF), archiveerr.Transient, ""},
		{"malformed receipt", 201, strings.NewReader("{"), archiveerr.Transient, "INVALID_RESPONSE"},
		{"oversized receipt", 201, strings.NewReader(strings.Repeat(" ", (16<<20)+1)), archiveerr.Transient, "INVALID_RESPONSE"},
		{"unknown status", 422, strings.NewReader(`{"code":"REF_CONFLICT"}`), "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := Client{Repository: repository.RepositoryClient{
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
			if archiveerr.NeedsObjects(err) != wantRepair {
				t.Fatalf("repair objects = %v, want %v", archiveerr.NeedsObjects(err), wantRepair)
			}
			if tc.kind == "" {
				var response *ResponseError
				var classified *archiveerr.Error
				if !errors.As(err, &response) || response.Status != tc.status || errors.As(err, &classified) {
					t.Fatalf("unknown status should preserve the response and leave publication pending: %v", err)
				}
			} else if !errors.Is(err, tc.kind) || archiveerr.Code(err) != tc.code {
				t.Fatalf("got %v (%q), want %v (%q)", err, archiveerr.Code(err), tc.kind, tc.code)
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
			c := Client{Repository: repository.RepositoryClient{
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
				if !errors.Is(err, archiveerr.Transient) {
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
