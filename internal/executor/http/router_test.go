package executorhttp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	api "github.com/goplus/rescratch/api/executor"
	scheduler "github.com/goplus/rescratch/api/scheduler"
)

func TestRouterRejectsUnknownEndpoint(t *testing.T) {
	r := Router{Clients: map[string]Client{}}
	if _, err := r.Dispatch(context.Background(), scheduler.Target{Endpoint: "http://missing"}, scheduler.Dispatch{}); err == nil {
		t.Fatal("unknown endpoint was accepted")
	}
}

func TestRouterDispatchesByEndpoint(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != api.DispatchPath {
			t.Errorf("path = %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"dispatch_id":"d","task_id":"t","attempt_id":"a","session_id":"s","lease_id":"l","task_type":"kind","state":"accepted"}`))
	}))
	defer server.Close()
	r := Router{Clients: map[string]Client{server.URL: {BaseURL: server.URL, Token: "scheduler-token-123456", HTTP: server.Client()}}}
	got, err := r.Dispatch(context.Background(), scheduler.Target{Endpoint: server.URL, SessionID: "s"}, scheduler.Dispatch{DispatchID: "d", TaskID: "t", AttemptID: "a", LeaseID: "l", TaskType: "kind"})
	if err != nil || got != scheduler.Accepted {
		t.Fatalf("dispatch = %v, %v", got, err)
	}
}

func TestRouterRecoveryUsesOriginalEndpoint(t *testing.T) {
	r := Router{Clients: make(map[string]Client)}
	ids := make(map[string]string)
	for _, id := range []string{"a", "b"} {
		token := "scheduler-token-123456-" + id
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Method != http.MethodGet || req.URL.Path != api.DispatchPath+"/"+id || req.Header.Get("Authorization") != "Bearer "+token {
				t.Errorf("节点 %s 收到错误的对账请求或令牌", id)
			}
			_, _ = w.Write([]byte(`{"dispatch_id":"` + id + `","session_id":"old","state":"succeeded"}`))
		}))
		t.Cleanup(srv.Close)
		ids[srv.URL] = id
		r.Clients[srv.URL] = Client{BaseURL: srv.URL, Token: token, HTTP: srv.Client()}
	}
	for endpoint, id := range ids {
		target := scheduler.Target{Endpoint: endpoint, SessionID: "old"}
		if got, err := r.Inspect(t.Context(), target, id); err != nil || got != scheduler.Accepted {
			t.Fatal(got, err)
		}
		if got, err := r.FinalReport(t.Context(), target, id); err != nil || got == nil || got.DispatchID != id || got.State != scheduler.AttemptSucceeded {
			t.Fatal(got, err)
		}
	}
	missing := scheduler.Target{Endpoint: "https://removed.example", SessionID: "old"}
	if got, err := r.Inspect(t.Context(), missing, "a"); got != scheduler.Unknown || !errors.Is(err, ErrEndpointNotConfigured) {
		t.Fatal(got, err)
	}
	if got, err := r.FinalReport(t.Context(), missing, "a"); got != nil || !errors.Is(err, ErrEndpointNotConfigured) {
		t.Fatal(got, err)
	}
}
