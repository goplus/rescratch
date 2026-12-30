package collect

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

func TestHTTPArchiveContract(t *testing.T) {
	data := []byte("original bytes")
	object := objectOf(data)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Error("missing service identity")
		}
		switch r.Method + " " + r.URL.Path {
		case "PUT /internal/v1/repos/scratch-1":
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"repoId":"scratch-1"}`)
		case "POST /internal/v1/repos/scratch-1/objects/check":
			var q struct{ Objects []map[string]string }
			if err := json.NewDecoder(r.Body).Decode(&q); err != nil || len(q.Objects) != 1 || q.Objects[0]["digest"] != object.SHA256 {
				t.Errorf("object check request: %v, %v", q, err)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"available": []map[string]any{
				{"algorithm": "sha256", "digest": object.SHA256, "sha256": object.SHA256, "size": object.Size},
			}, "missing": []any{}})
		case "PUT /internal/v1/repos/scratch-1/objects/" + object.SHA256:
			body, err := io.ReadAll(r.Body)
			if err != nil || !bytes.Equal(body, data) || r.ContentLength != object.Size || r.Header.Get("Content-Type") != "application/octet-stream" {
				t.Errorf("object upload: %s, length %d, %v", body, r.ContentLength, err)
			}
			w.WriteHeader(http.StatusNoContent)
		case "GET /internal/v1/repos/scratch-1/objects/" + object.SHA256:
			_, _ = w.Write(data)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	a := HTTPArchive{Client: srv.Client(), BaseURL: srv.URL, Token: "test-token", MaxObjectBytes: 100}
	unsupported := a
	unsupported.BaseURL = "ftp" + srv.URL[len("https"):]
	if err := unsupported.EnsureRepo(t.Context(), "scratch-1"); err == nil || err.Error() != "Storage requires HTTP or HTTPS" {
		t.Fatalf("unsupported Storage URL: %v", err)
	}
	if err := a.EnsureRepo(t.Context(), "scratch-1"); err != nil {
		t.Fatal(err)
	}
	reused := false
	ctx := httptrace.WithClientTrace(t.Context(), &httptrace.ClientTrace{GotConn: func(conn httptrace.GotConnInfo) {
		reused = conn.Reused
	}})
	if err := a.Put(ctx, "scratch-1", object, "", data); err != nil {
		t.Fatal(err)
	}
	if !reused {
		t.Fatal("Storage connection was not reused after the JSON response")
	}
	got, ok, err := a.Check(t.Context(), "scratch-1", "sha256", object.SHA256)
	if err != nil || !ok || got != object {
		t.Fatalf("object check: %v %t %v", got, ok, err)
	}
	body, ok, err := a.Read(t.Context(), "scratch-1", object.SHA256)
	if err != nil || !ok || !bytes.Equal(body, data) {
		t.Fatalf("object read: %v %t %v", body, ok, err)
	}
}

func TestHTTPArchiveDistinguishesMissingFromUnavailable(t *testing.T) {
	digest := objectOf([]byte("original bytes")).SHA256
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/internal/v1/repos/missing/objects/check":
			fmt.Fprintf(w, `{"available":[],"missing":[{"algorithm":"sha256","digest":%q}]}`, digest)
		case "/internal/v1/repos/missing/objects/" + digest:
			http.NotFound(w, r)
		case "/internal/v1/repos/unavailable/objects/check", "/internal/v1/repos/unavailable/objects/" + digest:
			http.Error(w, "storage offline", http.StatusServiceUnavailable)
		case "/internal/v1/repos/throttled/objects/check":
			w.WriteHeader(http.StatusTooManyRequests)
		case "/internal/v1/repos/malformed/objects/check":
			io.WriteString(w, `{"available":`)
		case "/internal/v1/repos/omitted/objects/check":
			io.WriteString(w, `{"available":[],"missing":[]}`)
		case "/internal/v1/repos/oversized/objects/check":
			fmt.Fprintf(w, `{"available":[],"missing":[{"algorithm":"sha256","digest":%q}]}`+strings.Repeat(" ", 64<<10), digest)
		case "/internal/v1/repos/oversized/objects/" + digest:
			io.WriteString(w, "12345")
		case "/internal/v1/repos/interrupted/objects/" + digest:
			w.Header().Set("Content-Length", "4")
			io.WriteString(w, "12")
		default:
			t.Errorf("unexpected Storage path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	a := HTTPArchive{Client: server.Client(), BaseURL: server.URL, Token: "test-token", MaxObjectBytes: 4}
	ctx := t.Context()
	if object, ok, err := a.Check(ctx, "missing", "sha256", digest); ok || err != nil || object != (Object{}) {
		t.Fatalf("missing object check = %v, %t, %v", object, ok, err)
	}
	if body, ok, err := a.Read(ctx, "missing", digest); ok || err != nil || body != nil {
		t.Fatalf("missing object read = %q, %t, %v", body, ok, err)
	}
	if _, ok, err := a.Check(ctx, "unavailable", "sha256", digest); ok || !errors.Is(err, errArchiveUnavailable) {
		t.Fatalf("unavailable object check = %t, %v", ok, err)
	} else if got := archiveFailureReason(err); got != "HTTP_503" {
		t.Fatalf("unavailable reason = %s", got)
	}
	if _, ok, err := a.Read(ctx, "unavailable", digest); ok || !errors.Is(err, errArchiveUnavailable) {
		t.Fatalf("unavailable object read = %t, %v", ok, err)
	}
	if _, ok, err := a.Check(ctx, "malformed", "sha256", digest); ok || err == nil || errors.Is(err, errArchiveUnavailable) {
		t.Fatalf("malformed object check = %t, %v", ok, err)
	} else if archiveapi.Code(err) != "INVALID_RESPONSE" {
		t.Fatalf("malformed response reason = %v", err)
	}
	if _, ok, err := a.Check(ctx, "oversized", "sha256", digest); ok || err == nil || errors.Is(err, errArchiveUnavailable) {
		t.Fatalf("oversized object check = %t, %v", ok, err)
	}
	if _, ok, err := a.Check(ctx, "omitted", "sha256", digest); ok || err == nil {
		t.Fatalf("omitted object check = %t, %v", ok, err)
	}
	if _, ok, err := a.Check(ctx, "throttled", "sha256", digest); ok || !errors.Is(err, errArchiveUnavailable) {
		t.Fatalf("throttled object check = %t, %v", ok, err)
	}
	if body, ok, err := a.Read(ctx, "oversized", digest); ok || err == nil || body != nil {
		t.Fatalf("oversized object read = %q, %t, %v", body, ok, err)
	}
	if body, ok, err := a.Read(ctx, "interrupted", digest); ok || !errors.Is(err, errArchiveUnavailable) || body != nil {
		t.Fatalf("interrupted object read = %q, %t, %v", body, ok, err)
	}
	server.Close()
	if _, ok, err := a.Check(ctx, "missing", "sha256", digest); ok || !errors.Is(err, errArchiveUnavailable) {
		t.Fatalf("transport failure = %t, %v", ok, err)
	}
}

func TestDispatchCheckAssets(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		var in archiveapi.ObjectCheckRequest
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || len(in.Objects) > 256 {
			t.Error(in, err)
		}
		var result archiveapi.ObjectCheckResponse
		for _, q := range in.Objects {
			result.Available = append(result.Available, archiveapi.AvailableObject{ObjectQuery: q, Object: Object{SHA256: q.Digest + q.Digest, Size: 10}})
		}
		if r.URL.Path == "/internal/v1/repos/bad/objects/check" {
			result.Available[0] = result.Available[1]
		}
		json.NewEncoder(w).Encode(result)
	}))
	defer srv.Close()
	a := HTTPArchive{Client: srv.Client(), BaseURL: srv.URL, Token: "test-token"}
	c := Collector{Archive: measuredArchive{a}, assetSlots: make(chan struct{}, 1)}
	var names []string
	for i := range 300 {
		names = append(names, fmt.Sprintf("%032x.png", i))
	}
	names = append(names, names[0])
	results, err := c.assets(t.Context(), scratch.RequestKey{}, "repo", names)
	if err != nil || len(results) != len(names) || requests.Load() != 2 {
		t.Fatal(len(results), requests.Load(), err)
	}
	for i, r := range results {
		if r.err != nil || r.name != names[i] || r.object.SHA256 != strings.Repeat(names[i][:32], 2) {
			t.Fatal(i, r)
		}
	}
	if _, err = c.assets(t.Context(), scratch.RequestKey{}, "bad", names); err == nil {
		t.Fatal("重复摘要掩盖缺项")
	}
}
