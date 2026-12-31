package schedulerhttp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

func TestExecutorPullHandlerAuthAndReplay(t *testing.T) {
	q := testPuller{}
	h, err := NewExecutorPullHandler(ExecutorPullConfig{Puller: q, Tokens: map[string]string{"secret": "executor-a"}})
	if err != nil {
		t.Fatal(err)
	}
	request := func(token, session, key string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, api.ExecutorPullPath, strings.NewReader(`{"max_items":1,"wait_ms":0}`))
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("X-Executor-Session", session)
		r.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if got := request("wrong", "s", "a").Code; got != http.StatusUnauthorized {
		t.Fatalf("unauthorized status = %d", got)
	}
	w := request("secret", "s", "a")
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"item_id":"a"`) {
		t.Fatalf("pull response = %d %s", w.Code, w.Body.String())
	}
	if replay := request("secret", "s", "a"); replay.Code != http.StatusOK || replay.Body.String() != w.Body.String() {
		t.Fatalf("replay response = %d %s", replay.Code, replay.Body.String())
	}
}

func TestExecutorPullHandlerRejectsReusedKey(t *testing.T) {
	q := testPuller{}
	h, err := NewExecutorPullHandler(ExecutorPullConfig{Puller: q, Tokens: map[string]string{"secret": "executor-a"}})
	if err != nil {
		t.Fatal(err)
	}
	call := func(body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, api.ExecutorPullPath, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer secret")
		r.Header.Set("X-Executor-Session", "s")
		r.Header.Set("Idempotency-Key", "same")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if call(`{"max_items":1,"wait_ms":0}`).Code != http.StatusOK {
		t.Fatal("first pull failed")
	}
	if got := call(`{"max_items":2,"wait_ms":0}`).Code; got != http.StatusConflict {
		t.Fatalf("reuse status = %d", got)
	}
}

func TestExecutorPullHandlerValidationBranches(t *testing.T) {
	q := testPuller{}
	if _, err := NewExecutorPullHandler(ExecutorPullConfig{}); err == nil {
		t.Fatal("empty config accepted")
	}
	if _, err := NewExecutorPullHandler(ExecutorPullConfig{Puller: q, Tokens: map[string]string{"": "e"}}); err == nil {
		t.Fatal("empty token accepted")
	}
	h, err := NewExecutorPullHandler(ExecutorPullConfig{Puller: q, Tokens: map[string]string{"secret": "e"}})
	if err != nil {
		t.Fatal(err)
	}
	request := func(method, auth, session, key, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, api.ExecutorPullPath, strings.NewReader(body))
		r.Header.Set("Authorization", auth)
		r.Header.Set("X-Executor-Session", session)
		r.Header.Set("Idempotency-Key", key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if request(http.MethodGet, "Bearer secret", "session-1", "k", "{}").Code != http.StatusNotFound {
		t.Fatal("method accepted")
	}
	if request(http.MethodPost, "Basic secret", "session-1", "k", "{}").Code != http.StatusUnauthorized {
		t.Fatal("basic auth accepted")
	}
	if request(http.MethodPost, "Bearer secret", "session-1", "k", "{}").Code != http.StatusBadRequest {
		t.Fatal("invalid pull body accepted")
	}
	if request(http.MethodPost, "Bearer secret", "session-1", "", `{"max_items":1}`).Code != http.StatusBadRequest {
		t.Fatal("missing idempotency key accepted")
	}
}

type testPuller struct{}

func (testPuller) Pull(_ context.Context, id api.PullIdentity, r api.PullRequest, key string) (api.PullResponse, error) {
	if key == "" || id.Validate() != nil || r.Validate() != nil {
		return api.PullResponse{}, errors.New("invalid pull")
	}
	if key == "same" && r.MaxItems == 2 {
		return api.PullResponse{}, scheduler.ErrPullIdempotencyReuse
	}
	return api.PullResponse{Items: []api.PullItem{{ItemID: "a"}}}, nil
}
