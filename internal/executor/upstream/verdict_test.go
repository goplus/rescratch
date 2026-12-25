package upstream

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	archive "github.com/goplus/rescratch/api/archive"
)

func TestVerdict(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      int
		body        string
		check, want Verdict
		code        string
	}{
		{"ok", 200, "ok", VerdictOK, VerdictOK, ""},
		{"hash", 200, "bad", VerdictHashMismatch, VerdictHashMismatch, "ASSET_HASH_MISMATCH"},
		{"thumbnail", 200, "bad", VerdictInvalidFormat, VerdictInvalidFormat, "INVALID_THUMBNAIL"},
		{"metadata", 200, "bad", VerdictInvalidMetadata, VerdictInvalidMetadata, "INVALID_METADATA"},
		{"empty", 200, "", VerdictEmpty, VerdictEmpty, "EMPTY_PROJECT_FILE"},
		{"too_large", 200, "large", VerdictOK, VerdictTooLarge, "UPSTREAM_RESPONSE_TOO_LARGE"},
		{"404", 404, "", VerdictEmpty, VerdictOK, "UPSTREAM_HTTP_404"},
		{"429", 429, "", VerdictEmpty, VerdictOK, "UPSTREAM_HTTP_429"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(tc.status); w.Write([]byte(tc.body)) }))
			defer server.Close()
			var audit RequestAttempt
			s := New(Config{
				Client:   server.Client(),
				Gate:     noopGate{},
				Attempts: 1,
				MaxBytes: 3,
			}, func(_ context.Context, a RequestAttempt) error { audit = a; return nil })
			out, err := s.Get(t.Context(), RequestKey{}, archive.EndpointAsset, "asset", server.URL, func([]byte) Verdict { return tc.check })
			if err != nil || out.Status != tc.status || out.Verdict != tc.want || audit.Succeeded != (tc.code == "") || (audit.ErrorCode == nil) != (tc.code == "") || audit.ErrorCode != nil && *audit.ErrorCode != tc.code {
				t.Fatalf("result=%+v audit=%+v err=%v", out, audit, err)
			}
		})
	}
}

type responseTransport func(*http.Request) (*http.Response, error)

func (f responseTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestUpstreamFailureClassification(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		code   string
		retry  bool
	}{
		{"no response", -1, "", "UPSTREAM_NETWORK_ERROR", true},
		{"000", 0, "", "UPSTREAM_HTTP_0", false},
		{"000 oversized", 0, "large", "UPSTREAM_RESPONSE_TOO_LARGE", false},
		{"005", 5, "", "UPSTREAM_HTTP_5", true},
		{"050", 50, "", "UPSTREAM_HTTP_50", true},
		{"500", 500, "", "UPSTREAM_HTTP_500", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{Transport: responseTransport(func(*http.Request) (*http.Response, error) {
				if tc.status < 0 {
					return nil, errors.New("connection failed")
				}
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})}
			var attempt RequestAttempt
			s := New(Config{Client: client, Gate: noopGate{}, Attempts: 1, MaxBytes: 3}, func(_ context.Context, a RequestAttempt) error { attempt = a; return nil })
			out, err := s.Get(t.Context(), RequestKey{}, archive.EndpointMetadata, "project:1", "https://example.invalid", nil)
			if err != nil || attempt.ErrorCode == nil || *attempt.ErrorCode != tc.code || (out.TransientFailure() != nil) != tc.retry {
				t.Fatalf("audit=%+v failure=%v err=%v", attempt, out.TransientFailure(), err)
			}
		})
	}
}
