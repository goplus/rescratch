package schedulerclient

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

const clientTestToken = "scheduler-client-test-token"

func TestClientMapsResponsesAndRejectsRedirect(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+clientTestToken {
			t.Fatal("missing bearer token")
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == api.TasksPath:
			_ = json.NewEncoder(w).Encode(api.TaskRef{TaskID: "task", WorkKey: "work"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, api.TasksPath+"/"):
			_ = json.NewEncoder(w).Encode(api.TaskSnapshot{TaskID: "task", Status: api.TaskSucceeded})
		case r.Method == http.MethodPost && r.URL.Path == api.EventsPath:
			_ = json.NewEncoder(w).Encode(api.EventPage{Events: []api.Event{{EventID: "event"}}, NextCursor: "cursor"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, api.DefaultsPath+"/"):
			_ = json.NewEncoder(w).Encode(api.UsageDefaults{Version: "v1", BaseObjects: 1, Usage: api.ResourceVector{api.HTTPRequests: 1}})
		case r.Method == http.MethodPost && r.URL.Path == api.BatchSubmitPath:
			_ = json.NewEncoder(w).Encode(api.BatchSubmitResponse{Items: []api.BatchSubmitItem{{WorkKey: "work", TaskID: "task", Status: "accepted"}}})
		case r.Method == http.MethodPost && r.URL.Path == api.ResultsPullPath:
			_ = json.NewEncoder(w).Encode(api.ResultsPullResponse{Items: []api.TaskSnapshot{}})
		case r.Method == http.MethodPost && r.URL.Path == api.ResultsAckPath:
			_ = json.NewEncoder(w).Encode(api.ResultsAckResponse{Items: []api.ResultsAckItem{{TaskID: "task", Status: "acked"}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, clientTestToken, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if ref, err := client.SubmitTask(t.Context(), api.TaskSpec{WorkKey: "work"}); err != nil || ref.TaskID != "task" {
		t.Fatalf("submit = %+v %v", ref, err)
	}
	if task, err := client.GetTask(t.Context(), "task"); err != nil || task.Status != api.TaskSucceeded {
		t.Fatalf("task = %+v %v", task, err)
	}
	if page, err := client.WatchEvents(t.Context(), api.EventCursor{SubscriptionID: "sub"}); err != nil || page.NextCursor != "cursor" {
		t.Fatalf("events = %+v %v", page, err)
	}
	if defaults, err := client.GetUsageDefaults(t.Context(), "kind"); err != nil || defaults.Version != "v1" {
		t.Fatalf("defaults = %+v %v", defaults, err)
	}
	if batch, err := client.BatchSubmit(t.Context(), api.BatchSubmitRequest{Group: "group", TaskType: "kind", Items: []api.BatchSubmitTask{{WorkKey: "work"}}}); err != nil || len(batch.Items) != 1 {
		t.Fatalf("batch = %+v %v", batch, err)
	}
	if results, err := client.PullResults(t.Context(), api.ResultsPullRequest{}); err != nil || results.Items == nil {
		t.Fatalf("results = %+v %v", results, err)
	}
	if ack, err := client.AckResults(t.Context(), api.ResultsAckRequest{TaskIDs: []string{"task"}}); err != nil || len(ack.Items) != 1 {
		t.Fatalf("ack = %+v %v", ack, err)
	}
}

func TestClientMapsQueueFullPermanentRejectAndExpiredCursor(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case api.TasksPath:
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusTooManyRequests)
				_ = json.NewEncoder(w).Encode(api.QueueFullError{Code: "QUEUE_FULL", Group: "group", Retryable: true, RetryAt: time.Now().UTC().Add(time.Minute)})
				return
			}
		case api.TasksPath + "/task":
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = w.Write([]byte(`{"code":"INVALID_TASK"}`))
		case api.EventsPath:
			w.WriteHeader(http.StatusGone)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, clientTestToken, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	var full *api.QueueFullError
	if _, err := client.SubmitTask(t.Context(), api.TaskSpec{}); !errors.As(err, &full) || full.Group != "group" {
		t.Fatalf("queue full = %v", err)
	}
	var reject *api.PermanentRejectError
	if _, err := client.GetTask(t.Context(), "task"); !errors.As(err, &reject) || reject.Code != "INVALID_TASK" {
		t.Fatalf("reject = %v", err)
	}
	if _, err := client.WatchEvents(t.Context(), api.EventCursor{}); !errors.Is(err, api.ErrCursorExpired) {
		t.Fatalf("expired = %v", err)
	}
}

func TestClientValidatesSchedulerURLAndToken(t *testing.T) {
	for _, base := range []string{"http://example.com", "http://127.0.0.1:8093/path", "not a URL"} {
		if _, err := NewClient(base, clientTestToken, http.DefaultClient); err == nil {
			t.Fatalf("accepted scheduler URL %q", base)
		}
	}
	if _, err := NewClient("http://127.0.0.1:8093", "short", http.DefaultClient); err == nil {
		t.Fatal("accepted short token")
	}
	if _, err := NewClient("http://127.0.0.1:8093", clientTestToken, http.DefaultClient); err != nil {
		t.Fatal(err)
	}
}
