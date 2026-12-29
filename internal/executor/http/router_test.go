package executorhttp

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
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
	r := Router{Verified: map[string]string{server.URL: "node"}, Clients: map[string]Client{server.URL: {BaseURL: server.URL, Token: "scheduler-token-123456", HTTP: server.Client()}}}
	got, err := r.Dispatch(context.Background(), scheduler.Target{ExecutorID: "node", Endpoint: server.URL, SessionID: "s"}, scheduler.Dispatch{DispatchID: "d", TaskID: "t", AttemptID: "a", LeaseID: "l", TaskType: "kind"})
	if err != nil || got != scheduler.Accepted {
		t.Fatalf("dispatch = %v, %v", got, err)
	}
}

func TestRouterRecoveryUsesOriginalEndpoint(t *testing.T) {
	r := Router{Clients: make(map[string]Client)}
	ids := make(map[string]string)
	r.Verified = ids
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
		target := scheduler.Target{ExecutorID: id, Endpoint: endpoint + "/", SessionID: "old"}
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

func TestRouterNeverFencesReusedAddress(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.URL.Path {
		case api.DispatchPath + "/lost":
			w.WriteHeader(404)
			_, _ = w.Write([]byte(`{"code":"DISPATCH_NOT_FOUND"}`))
		case api.HeartbeatPath:
			_, _ = w.Write([]byte(`{"executor_id":"B","session_id":"new","state":"ready"}`))
		default:
			t.Errorf("地址已复用，不允许请求 %s", r.URL.Path)
		}
	}))
	defer srv.Close()
	r := Router{Clients: map[string]Client{srv.URL: {BaseURL: srv.URL, HTTP: srv.Client(), Token: testToken}}, Verified: map[string]string{}}
	target := scheduler.Target{Endpoint: srv.URL, ExecutorID: "A", SessionID: "old"}
	for _, id := range []string{"", "B", "A"} {
		// 最后一种情况模拟本轮心跳通过后、封存之前发生地址切换。
		r.Verified[srv.URL] = id
		status, err := r.Inspect(t.Context(), target, "lost")
		if status != scheduler.Unknown || !errors.Is(err, ErrIdentityMismatch) || !errors.Is(err, scheduler.ErrRecoveryDeferred) {
			t.Fatal(status, err)
		}
		if id != "A" && calls.Load() != 0 {
			t.Fatal("向未验证的节点查询了旧任务")
		}
	}
	if calls.Load() != 2 || r.Verified[srv.URL] != "" {
		t.Fatal(calls.Load(), r.Verified)
	}
}

func TestRouterDefersFailedFinalLookupOnlyForOriginalNode(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(503)
	}))
	defer srv.Close()
	r := Router{Clients: map[string]Client{srv.URL: {BaseURL: srv.URL, HTTP: srv.Client(), Token: testToken}}, Verified: map[string]string{srv.URL: "A", "https://b": "B"}}
	target := scheduler.Target{Endpoint: srv.URL, ExecutorID: "A", SessionID: "old"}
	if _, err := r.FinalReport(t.Context(), target, "a"); !errors.Is(err, scheduler.ErrRecoveryDeferred) {
		t.Fatal(err)
	}
	if _, err := r.Inspect(t.Context(), target, "b"); !errors.Is(err, scheduler.ErrRecoveryDeferred) {
		t.Fatal(err)
	}
	if calls.Load() != 1 || r.Verified["https://b"] != "B" {
		t.Fatal(calls.Load(), r.Verified)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.Inspect(ctx, target, "c"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
