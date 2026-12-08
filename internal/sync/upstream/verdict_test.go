package upstream

import (
	"context"
	archive "github.com/goplus/rescratch/api/archive"
	"net/http"
	"net/http/httptest"
	"testing"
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
