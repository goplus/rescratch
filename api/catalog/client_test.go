package catalog

import (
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
		{"connection lost", 0, nil, archiveerr.Transient, ""},
		{"incomplete body", 200, iotest.ErrReader(io.ErrUnexpectedEOF), archiveerr.Transient, ""},
		{"malformed receipt", 201, strings.NewReader("{"), archiveerr.Transient, ""},
		{"oversized receipt", 201, strings.NewReader(strings.Repeat(" ", (16<<20)+1)), archiveerr.Transient, ""},
		{"unknown status", 422, strings.NewReader(`{"code":"REF_CONFLICT"}`), "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := Client{Repository: repository.RepositoryClient{
				BaseURL: "https://git.example", Token: "test",
				Client: &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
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
