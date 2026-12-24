package executorhttp

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
)

const testToken = "executor-test-token-123"

func testHandler(t *testing.T) http.Handler {
	t.Helper()
	runtime := &executor.Runtime{
		Store: executor.NewMemoryStore(),
		Handlers: handler.Registry(handler.Operations{
			Metadata: func(context.Context, handler.ProjectMetadataPayload, executor.Progress) (executor.Result, error) {
				return executor.Result{ResultRef: "result/meta-1", Facts: json.RawMessage(`{"changed":true}`)}, nil
			},
		}),
	}
	h, err := NewHandler(Service{Runtime: runtime, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func TestDispatchInspectAndResult(t *testing.T) {
	h := testHandler(t)
	dispatch := schedulerapi.Dispatch{
		DispatchID: "dispatch-1", TaskID: "task-1", AttemptID: "attempt-1", LeaseID: "lease-1",
		TaskType: string(schedulerapi.ProjectMetadata), Payload: json.RawMessage(`{"ProjectIDs":[1]}`),
	}
	server := httptest.NewServer(h)
	defer server.Close()
	req, err := http.NewRequest(http.MethodPost, server.URL+"/internal/v1/executor/dispatch", strings.NewReader(mustJSON(dispatch)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("dispatch status = %d", resp.StatusCode)
	}
	resp.Body.Close()
	inspect, err := http.NewRequest(http.MethodGet, server.URL+"/internal/v1/executor/dispatch/dispatch-1", nil)
	if err != nil {
		t.Fatal(err)
	}
	inspect.Header.Set("Authorization", "Bearer "+testToken)
	response, err := server.Client().Do(inspect)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var run executor.Run
	if err := json.NewDecoder(response.Body).Decode(&run); err != nil || run.State != executor.RunSucceeded {
		t.Fatalf("inspect response = %+v, err=%v", run, err)
	}
	result, err := http.NewRequest(http.MethodGet, server.URL+"/internal/v1/executor/results/result/meta-1", nil)
	if err != nil {
		t.Fatal(err)
	}
	result.Header.Set("Authorization", "Bearer "+testToken)
	resultResponse, err := server.Client().Do(result)
	if err != nil {
		t.Fatal(err)
	}
	defer resultResponse.Body.Close()
	var got executor.Result
	if err := json.NewDecoder(resultResponse.Body).Decode(&got); err != nil || got.ResultRef != "result/meta-1" {
		t.Fatalf("result response = %+v, err=%v", got, err)
	}
}

func TestUnauthorizedAndInvalidPayload(t *testing.T) {
	h := testHandler(t)
	server := httptest.NewServer(h)
	defer server.Close()
	for _, tc := range []struct {
		name   string
		token  string
		method string
		body   string
		want   int
	}{
		{"missing token", "", http.MethodGet, "", http.StatusUnauthorized},
		{"bad token", "wrong-token-123456", http.MethodGet, "", http.StatusUnauthorized},
		{"bad json", testToken, http.MethodPost, "{", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, server.URL+"/internal/v1/executor/dispatch", strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			resp, err := server.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tc.want)
			}
		})
	}
}

func mustJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func TestRuntimeDispatchResponses(t *testing.T) {
	rt := &executor.Runtime{
		Store:    executor.NewMemoryStore(),
		Handlers: handler.Registry(handler.Operations{}),
	}
	h, err := NewHandler(Service{Runtime: rt, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	d := schedulerapi.Dispatch{
		DispatchID: "dispatch", TaskID: "t", AttemptID: "a", LeaseID: "l",
		TaskType: string(schedulerapi.ProjectMetadata), Payload: json.RawMessage(`{"ProjectIDs":[1]}`),
	}
	post := func(want int) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/internal/v1/executor/dispatch", strings.NewReader(mustJSON(d)))
		req.Header.Set("Authorization", "Bearer "+testToken)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("响应 %d，期望 %d，内容 %s", rec.Code, want, rec.Body.String())
		}
		return rec.Body.String()
	}
	if _, _, err := rt.Store.Begin(t.Context(), d, time.Now()); err != nil {
		t.Fatal(err)
	}
	if got := post(http.StatusAccepted); !strings.Contains(got, `"state":"accepted"`) {
		t.Fatal(got)
	}
	d.TaskID = "other"
	post(http.StatusConflict)
	d.DispatchID = "another"
	first := post(http.StatusOK)
	if !strings.Contains(first, `"state":"failed"`) || first != post(http.StatusOK) {
		t.Fatal(first)
	}
	d.DispatchID = "expired"
	d.Deadline = new(time.Unix(10, 0))
	post(http.StatusUnprocessableEntity)
	d.DispatchID = ""
	post(http.StatusUnprocessableEntity)
}
