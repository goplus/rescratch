package sched

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestPullAndPushUseExecutorHeaders(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer scheduler-token" || r.Header.Get("X-Executor-Session") != "session-1" || r.Header.Get("X-Request-ID") == "" || r.Header.Get("Idempotency-Key") == "" || r.Header.Get("X-Request-ID") == r.Header.Get("Idempotency-Key") {
			t.Fatalf("missing scheduler headers: %+v", r.Header)
		}
		switch r.URL.Path {
		case PullPath:
			var in PullRequest
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.MaxItems != 8 || in.WaitMS != 1000 {
				t.Fatalf("pull body: %+v %v", in, err)
			}
			_ = json.NewEncoder(w).Encode(PullResponse{Items: []Item{{ItemID: "item-1", ProjectID: 84001, LeaseID: "lease-1", LeaseExpiresAt: time.Now().UTC()}}, QueueDepth: 3})
		case PushPath:
			var in PushRequest
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil || len(in.Reports) != 1 || in.Reports[0].State != StateSucceeded {
				t.Fatalf("push body: %+v %v", in, err)
			}
			_ = json.NewEncoder(w).Encode(PushResponse{Accepted: []ReportAck{{ItemID: "item-1", State: StateSucceeded}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c, err := NewClient(server.URL, "scheduler-token", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	pull, err := c.Pull(t.Context(), PullRequest{SessionID: "session-1", RequestID: "request-1", IdempotencyKey: "pull-1", MaxItems: 8, WaitMS: 1000})
	if err != nil || len(pull.Items) != 1 || pull.QueueDepth != 3 {
		t.Fatalf("pull = %+v, %v", pull, err)
	}
	push, err := c.Push(t.Context(), PushRequest{SessionID: "session-1", RequestID: "request-2", IdempotencyKey: "push-1", Reports: []Report{{ItemID: "item-1", LeaseID: "lease-1", State: StateSucceeded}}})
	if err != nil || len(push.Accepted) != 1 {
		t.Fatalf("push = %+v, %v", push, err)
	}
}

func TestPullValidationAndTypedError(t *testing.T) {
	c, err := NewClient("http://127.0.0.1:8093", "scheduler-token", http.DefaultClient)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Pull(t.Context(), PullRequest{SessionID: "s", RequestID: "r", IdempotencyKey: "pull-1", MaxItems: 0}); err == nil {
		t.Fatal("accepted invalid max_items")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte(`{"code":"LEASE_EXPIRED","message":"expired","retryable":false}`))
	}))
	defer server.Close()
	c, err = NewClient(server.URL, "scheduler-token", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Push(t.Context(), PushRequest{SessionID: "s", RequestID: "r", IdempotencyKey: "push-1", Reports: []Report{{ItemID: "i", LeaseID: "l", State: StateSucceeded}}})
	var typed *Error
	if err == nil || !errors.As(err, &typed) || typed.Code != "LEASE_EXPIRED" || typed.Status != http.StatusConflict {
		t.Fatalf("error = %v", err)
	}
}
