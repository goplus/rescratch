package executorhttp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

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
		if r.URL.Path != "/internal/v1/executor/dispatch" {
			t.Fatalf("path = %s", r.URL.Path)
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
