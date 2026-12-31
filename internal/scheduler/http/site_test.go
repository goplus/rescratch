package schedulerhttp

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

type siteStub struct {
	submitErr   error
	getErr      error
	eventsErr   error
	defaultsErr error
}

func (s siteStub) SubmitTask(context.Context, api.TaskSpec) (api.TaskRef, error) {
	if s.submitErr != nil {
		return api.TaskRef{}, s.submitErr
	}
	return api.TaskRef{TaskID: "00000000-0000-0000-0000-000000000001", WorkKey: "work"}, nil
}
func (s siteStub) GetTask(context.Context, string) (api.TaskSnapshot, error) {
	if s.getErr != nil {
		return api.TaskSnapshot{}, s.getErr
	}
	return api.TaskSnapshot{TaskID: "00000000-0000-0000-0000-000000000001", Status: api.TaskSucceeded}, nil
}
func (s siteStub) WatchEvents(context.Context, api.EventCursor) (api.EventPage, error) {
	if s.eventsErr != nil {
		return api.EventPage{}, s.eventsErr
	}
	return api.EventPage{Events: []api.Event{}, NextCursor: "cursor"}, nil
}
func (s siteStub) GetUsageDefaults(context.Context, string) (api.UsageDefaults, error) {
	if s.defaultsErr != nil {
		return api.UsageDefaults{}, s.defaultsErr
	}
	return api.UsageDefaults{Version: "v1", BaseObjects: 1, Usage: api.ResourceVector{api.HTTPRequests: 1}}, nil
}
func (s siteStub) BatchSubmit(context.Context, api.BatchSubmitRequest) (api.BatchSubmitResponse, error) {
	return api.BatchSubmitResponse{Items: []api.BatchSubmitItem{{WorkKey: "work", TaskID: "00000000-0000-0000-0000-000000000001", Status: "accepted"}}}, nil
}
func (s siteStub) PullResults(context.Context, api.ResultsPullRequest) (api.ResultsPullResponse, error) {
	return api.ResultsPullResponse{Items: []api.TaskSnapshot{}}, nil
}
func (s siteStub) AckResults(_ context.Context, request api.ResultsAckRequest) (api.ResultsAckResponse, error) {
	items := make([]api.ResultsAckItem, len(request.TaskIDs))
	for i, id := range request.TaskIDs {
		items[i] = api.ResultsAckItem{TaskID: id, Status: "acked"}
	}
	return api.ResultsAckResponse{Items: items}, nil
}

const siteTestToken = "scheduler-site-test-token"

func siteRequest(h http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	return res
}

func TestHandlerAuthenticatesAndMapsSchedulerContract(t *testing.T) {
	full := &api.QueueFullError{Code: "QUEUE_FULL", Group: "scratch-discovery", Retryable: true, RetryAt: time.Now().UTC().Add(time.Minute)}
	h, err := NewHandler(siteStub{submitErr: full}, siteTestToken)
	if err != nil {
		t.Fatal(err)
	}
	path := api.TasksPath
	if got := siteRequest(h, http.MethodPost, path, "", `{}`); got.Code != http.StatusUnauthorized || got.Header().Get("WWW-Authenticate") != "Bearer" {
		t.Fatalf("unauthorized = %d %s", got.Code, got.Body)
	}
	if got := siteRequest(h, http.MethodPost, path, siteTestToken, `{"unknown":true}`); got.Code != http.StatusBadRequest {
		t.Fatalf("unknown field = %d %s", got.Code, got.Body)
	}
	if got := siteRequest(h, http.MethodPost, path, siteTestToken, `{"submitter":"scratch","work_key":"work","task_type":"kind","group":"group","payload":{},"expected_value":0,"eligible_at":"2026-01-01T00:00:00Z"}`); got.Code != http.StatusTooManyRequests {
		t.Fatalf("queue full = %d %s", got.Code, got.Body)
	}
	var got api.QueueFullError
	if err := json.Unmarshal(siteRequest(h, http.MethodPost, path, siteTestToken, `{"submitter":"scratch","work_key":"work","task_type":"kind","group":"group","payload":{},"expected_value":0,"eligible_at":"2026-01-01T00:00:00Z"}`).Body.Bytes(), &got); err != nil || got.Code != "QUEUE_FULL" || !got.Retryable {
		t.Fatalf("queue full body = %+v %v", got, err)
	}
}

func TestHandlerMapsPermanentRejectCursorExpiryAndNotFound(t *testing.T) {
	h, err := NewHandler(siteStub{
		submitErr:   &api.PermanentRejectError{Code: "INVALID_TASK"},
		getErr:      sql.ErrNoRows,
		eventsErr:   sql.ErrNoRows,
		defaultsErr: sql.ErrNoRows,
	}, siteTestToken)
	if err != nil {
		t.Fatal(err)
	}
	spec := `{"submitter":"scratch","work_key":"work","task_type":"kind","group":"group","payload":{},"expected_value":0,"eligible_at":"2026-01-01T00:00:00Z"}`
	if got := siteRequest(h, http.MethodPost, api.TasksPath, siteTestToken, spec); got.Code != http.StatusUnprocessableEntity || !strings.Contains(got.Body.String(), `"code":"INVALID_TASK"`) {
		t.Fatalf("reject = %d %s", got.Code, got.Body)
	}
	if got := siteRequest(h, http.MethodGet, api.TasksPath+"/00000000-0000-0000-0000-000000000001", siteTestToken, ""); got.Code != http.StatusNotFound {
		t.Fatalf("missing task = %d %s", got.Code, got.Body)
	}
	if got := siteRequest(h, http.MethodPost, api.EventsPath, siteTestToken, `{"subscription_id":"scratch-discovery","cursor":"old","limit":10}`); got.Code != http.StatusGone {
		t.Fatalf("expired cursor = %d %s", got.Code, got.Body)
	}
	if got := siteRequest(h, http.MethodGet, api.DefaultsPath+"/kind", siteTestToken, ""); got.Code != http.StatusNotFound {
		t.Fatalf("missing defaults = %d %s", got.Code, got.Body)
	}
}

func TestHandlerRoutesDiscoveryBatchHandoff(t *testing.T) {
	h, err := NewHandler(siteStub{}, siteTestToken)
	if err != nil {
		t.Fatal(err)
	}
	if got := siteRequest(h, http.MethodPost, api.BatchSubmitPath, siteTestToken, `{"group":"group","task_type":"kind","items":[{"work_key":"work"}]}`); got.Code != http.StatusOK || !strings.Contains(got.Body.String(), `"accepted"`) {
		t.Fatalf("batch submit = %d %s", got.Code, got.Body)
	}
	if got := siteRequest(h, http.MethodPost, api.ResultsPullPath, siteTestToken, `{}`); got.Code != http.StatusOK || !strings.Contains(got.Body.String(), `"items"`) {
		t.Fatalf("results pull = %d %s", got.Code, got.Body)
	}
	if got := siteRequest(h, http.MethodPost, api.ResultsAckPath, siteTestToken, `{"task_ids":["task"]}`); got.Code != http.StatusOK || !strings.Contains(got.Body.String(), `"acked"`) {
		t.Fatalf("results ack = %d %s", got.Code, got.Body)
	}
	if got := siteRequest(h, http.MethodPost, api.ResultsAckPath, siteTestToken, `{}`); got.Code != http.StatusBadRequest {
		t.Fatalf("invalid results ack = %d %s", got.Code, got.Body)
	}
}

func TestHandlerRejectsInvalidConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name  string
		site  api.ConfiguredSite
		token string
	}{
		{"nil site", nil, siteTestToken},
		{"short token", siteStub{}, "short"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewHandler(tc.site, tc.token); err == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
	if !errors.Is(api.ErrCursorExpired, api.ErrCursorExpired) {
		t.Fatal("cursor error must remain comparable")
	}
}

func TestHandlerWithPullRoutesAndRejectsInvalidPullConfig(t *testing.T) {
	q := scheduler.NewReadyQueue()
	h, err := NewHandlerWithPull(siteStub{}, siteTestToken, ExecutorPullConfig{Queue: q, Tokens: map[string]string{"executor-token": "executor"}})
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest(http.MethodPost, api.ExecutorPullPath, strings.NewReader(`{"max_items":1,"wait_ms":0}`))
	r.Header.Set("Authorization", "Bearer executor-token")
	r.Header.Set("X-Executor-Session", "session")
	r.Header.Set("Idempotency-Key", "pull")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("pull route status = %d %s", w.Code, w.Body.String())
	}
	if _, err := NewHandlerWithPull(siteStub{}, siteTestToken, ExecutorPullConfig{}); err == nil {
		t.Fatal("invalid pull config accepted")
	}
}
