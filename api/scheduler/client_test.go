package schedulerapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const clientTestToken = "scheduler-client-test-token"

func TestClientMapsResponsesAndRejectsRedirect(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+clientTestToken {
			t.Fatal("missing bearer token")
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == TasksPath:
			_ = json.NewEncoder(w).Encode(TaskRef{TaskID: "task", WorkKey: "work"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, TasksPath+"/"):
			_ = json.NewEncoder(w).Encode(TaskSnapshot{TaskID: "task", Status: TaskSucceeded})
		case r.Method == http.MethodPost && r.URL.Path == EventsPath:
			_ = json.NewEncoder(w).Encode(EventPage{Events: []Event{{EventID: "event"}}, NextCursor: "cursor"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, DefaultsPath+"/"):
			_ = json.NewEncoder(w).Encode(UsageDefaults{Version: "v1", BaseObjects: 1, Usage: ResourceVector{HTTPRequests: 1}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, clientTestToken, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if ref, err := client.SubmitTask(t.Context(), TaskSpec{WorkKey: "work"}); err != nil || ref.TaskID != "task" {
		t.Fatalf("submit = %+v %v", ref, err)
	}
	if task, err := client.GetTask(t.Context(), "task"); err != nil || task.Status != TaskSucceeded {
		t.Fatalf("task = %+v %v", task, err)
	}
	if page, err := client.WatchEvents(t.Context(), EventCursor{SubscriptionID: "sub"}); err != nil || page.NextCursor != "cursor" {
		t.Fatalf("events = %+v %v", page, err)
	}
	if defaults, err := client.GetUsageDefaults(t.Context(), "kind"); err != nil || defaults.Version != "v1" {
		t.Fatalf("defaults = %+v %v", defaults, err)
	}
}

func TestClientMapsQueueFullPermanentRejectAndExpiredCursor(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case TasksPath:
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusTooManyRequests)
				_ = json.NewEncoder(w).Encode(QueueFullError{Code: "QUEUE_FULL", Group: "group", Retryable: true, RetryAt: time.Now().UTC().Add(time.Minute)})
				return
			}
		case TasksPath + "/task":
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = w.Write([]byte(`{"code":"INVALID_TASK"}`))
		case EventsPath:
			w.WriteHeader(http.StatusGone)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, clientTestToken, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	var full *QueueFullError
	if _, err := client.SubmitTask(t.Context(), TaskSpec{}); !errors.As(err, &full) || full.Group != "group" {
		t.Fatalf("queue full = %v", err)
	}
	var reject *PermanentRejectError
	if _, err := client.GetTask(t.Context(), "task"); !errors.As(err, &reject) || reject.Code != "INVALID_TASK" {
		t.Fatalf("reject = %v", err)
	}
	if _, err := client.WatchEvents(t.Context(), EventCursor{}); !errors.Is(err, ErrCursorExpired) {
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
