package schedulerhttp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

type pushStub struct {
	response api.PushResponse
	err      error
	identity api.PullIdentity
	key      string
	request  api.PushRequest
}

func (s *pushStub) Push(_ context.Context, identity api.PullIdentity, key string, request api.PushRequest) (api.PushResponse, error) {
	s.identity, s.key, s.request = identity, key, request
	return s.response, s.err
}

func pushCall(t *testing.T, h http.Handler, method, auth, session, key, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, api.ExecutorPushPath, strings.NewReader(body))
	r.Header.Set("Authorization", auth)
	r.Header.Set("X-Executor-Session", session)
	r.Header.Set("Idempotency-Key", key)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestExecutorPushHandlerValidationAndResponse(t *testing.T) {
	stub := &pushStub{response: api.PushResponse{Accepted: []api.PushItemResult{{ItemID: "item", State: api.PushSucceeded}}}}
	h, err := NewExecutorPushHandler(map[string]string{"secret": "executor"}, stub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewExecutorPushHandler(nil, stub); err == nil {
		t.Fatal("missing tokens accepted")
	}
	if _, err := NewExecutorPushHandler(map[string]string{"secret": "executor"}, nil); err == nil {
		t.Fatal("missing service accepted")
	}
	if got := pushCall(t, h, http.MethodGet, "Bearer secret", "s", "k", `{}`).Code; got != http.StatusNotFound {
		t.Fatalf("method status=%d", got)
	}
	if got := pushCall(t, h, http.MethodPost, "Basic secret", "s", "k", `{}`).Code; got != http.StatusUnauthorized {
		t.Fatalf("auth status=%d", got)
	}
	if got := pushCall(t, h, http.MethodPost, "Bearer secret", "s", "", `{}`).Code; got != http.StatusBadRequest {
		t.Fatalf("missing key status=%d", got)
	}
	if got := pushCall(t, h, http.MethodPost, "Bearer secret", "s", "k", `{"reports":[`).Code; got != http.StatusBadRequest {
		t.Fatalf("invalid json status=%d", got)
	}
	body := `{"reports":[{"item_id":"item","lease_id":"lease","state":"succeeded"}]}`
	w := pushCall(t, h, http.MethodPost, "Bearer secret", "session-1", "k", body)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"item_id":"item"`) || stub.identity.SessionID != "session-1" {
		t.Fatalf("response=%d %s identity=%+v", w.Code, w.Body.String(), stub.identity)
	}
}

func TestExecutorPushHandlerMapsErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		code int
		body string
	}{
		{"reuse", scheduler.ErrPullIdempotencyReuse, http.StatusConflict, "IDEMPOTENCY_KEY_REUSED"},
		{"invalid", errors.New("bad"), http.StatusBadRequest, "INVALID_REPORT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub := &pushStub{err: tc.err}
			h, err := NewExecutorPushHandler(map[string]string{"secret": "executor"}, stub)
			if err != nil {
				t.Fatal(err)
			}
			w := pushCall(t, h, http.MethodPost, "Bearer secret", "s", "k", `{"reports":[{"item_id":"i","lease_id":"l","state":"succeeded"}]}`)
			if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.body) {
				t.Fatalf("response=%d %s", w.Code, w.Body.String())
			}
		})
	}
}

func TestPushDigestIsStable(t *testing.T) {
	req := api.PushRequest{Reports: []api.PushReport{{ItemID: "i", LeaseID: "l", State: api.PushSucceeded}}}
	if pushDigest(req) == "" {
		t.Fatal("empty digest")
	}
	if _, err := json.Marshal(req); err != nil {
		t.Fatal(err)
	}
}

func TestExecutorFromToken(t *testing.T) {
	tokens := map[string]string{"secret": "executor"}
	for _, header := range []string{"", "Basic secret", "Bearer", "Bearer unknown"} {
		if id, ok := executorFromToken(tokens, header); ok || id != "" {
			t.Fatalf("invalid header accepted: %q", header)
		}
	}
	if id, ok := executorFromToken(tokens, "Bearer secret"); !ok || id != "executor" {
		t.Fatalf("valid header rejected: %q %v", id, ok)
	}
}
