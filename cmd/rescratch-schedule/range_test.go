package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/sync"
)

func TestRangeBatching(t *testing.T) {
	if got := rangeBatchCount(10000, 200000); got != 191 {
		t.Fatalf("batch count = %d, want 191", got)
	}
	first := nextRangeBatch(10000, 200000, 1)
	if first.StartID != 10000 || first.EndID != 10999 || len(first.IDs) != 1000 || first.IDs[999] != 10999 {
		t.Fatalf("first batch = %+v", first)
	}
	last := nextRangeBatch(200000, 200000, 191)
	if last.StartID != 200000 || last.EndID != 200000 || !reflect.DeepEqual(last.IDs, []int64{200000}) {
		t.Fatalf("last batch = %+v", last)
	}
	if _, _, err := parseRange("100", "99"); err == nil {
		t.Fatal("accepted descending range")
	}
	if _, _, err := parseRange("0", "1"); err == nil {
		t.Fatal("accepted non-positive start")
	}
}

func TestRunRangeSubmitsSequentialBatches(t *testing.T) {
	token := "test-schedule-file-token"
	var mu sync.Mutex
	var batches [][]int64
	var runs []uuid.UUID
	completed := make(map[uuid.UUID]bool)
	queries := make(map[uuid.UUID]int)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == api.ScheduleSubmissionsPath {
			_ = json.NewEncoder(w).Encode(api.SubmissionAttempt{Attempt: 1})
			return
		}
		if r.URL.Path == api.RunsPath && r.Method == http.MethodPost {
			var req api.SubmitRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			if len(runs) > 0 && !completed[runs[len(runs)-1]] {
				mu.Unlock()
				t.Error("next batch was submitted before the previous run completed")
				return
			}
			id := uuid.New()
			batches = append(batches, append([]int64(nil), req.ProjectIDs...))
			runs = append(runs, id)
			mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(api.Run{RunID: id, Status: "running", ProjectCount: len(req.ProjectIDs)})
			return
		}
		if strings.HasPrefix(r.URL.Path, api.RunsPath+"/") && r.Method == http.MethodGet {
			id, err := uuid.Parse(strings.TrimPrefix(r.URL.Path, api.RunsPath+"/"))
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			queries[id]++
			if queries[id] > 1 {
				completed[id] = true
			}
			mu.Unlock()
			status := "running"
			if queries[id] > 1 {
				status = "succeeded"
			}
			_ = json.NewEncoder(w).Encode(api.Run{RunID: id, Status: status})
			return
		}
		http.NotFound(w, r)
	}))
	defer s.Close()
	var output bytes.Buffer
	if err := runRange(t.Context(), s.Client(), s.URL, token, 1, 2001, 0, &output); err != nil {
		t.Fatal(err)
	}
	if len(batches) != 3 || len(batches[0]) != 1000 || len(batches[1]) != 1000 || len(batches[2]) != 1 {
		t.Fatalf("batch sizes = %v", []int{len(batches[0]), len(batches[1]), len(batches[2])})
	}
	if batches[0][0] != 1 || batches[1][0] != 1001 || batches[2][0] != 2001 || !strings.Contains(output.String(), "scheduler completed") {
		t.Fatalf("unexpected batches or log: %s", output.String())
	}
}

func TestRunRangeStopsAfterFailedBatch(t *testing.T) {
	var posts int
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == api.ScheduleSubmissionsPath {
			_ = json.NewEncoder(w).Encode(api.SubmissionAttempt{Attempt: 1})
			return
		}
		if r.URL.Path == api.RunsPath && r.Method == http.MethodPost {
			posts++
			id := uuid.New()
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(api.Run{RunID: id, Status: "running", ProjectCount: 1000})
			return
		}
		if r.Method == http.MethodGet {
			id, _ := uuid.Parse(strings.TrimPrefix(r.URL.Path, api.RunsPath+"/"))
			_ = json.NewEncoder(w).Encode(api.Run{RunID: id, Status: "failed"})
			return
		}
		http.NotFound(w, r)
	}))
	defer s.Close()
	var output bytes.Buffer
	err := runRange(t.Context(), s.Client(), s.URL, "test-schedule-file-token", 1, 2001, 0, &output)
	if err == nil || posts != 1 || !strings.Contains(output.String(), "failed=1") {
		t.Fatalf("error=%v posts=%d log=%s", err, posts, output.String())
	}
}

func TestRangeRequestIDsAreGenerated(t *testing.T) {
	var requestIDs []string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == api.ScheduleSubmissionsPath {
			var update api.SubmissionUpdate
			if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
				t.Error(err)
			}
			if update.Action == api.SubmissionStart {
				requestIDs = append(requestIDs, update.ClientRequestID)
			}
			_ = json.NewEncoder(w).Encode(api.SubmissionAttempt{Attempt: 1})
			return
		}
		if r.URL.Path == api.RunsPath {
			id := uuid.New()
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(api.Run{RunID: id, Status: "succeeded", ProjectCount: 1})
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, api.RunsPath+"/") {
			id, _ := uuid.Parse(strings.TrimPrefix(r.URL.Path, api.RunsPath+"/"))
			_ = json.NewEncoder(w).Encode(api.Run{RunID: id, Status: "succeeded", ProjectCount: 1})
			return
		}
		http.NotFound(w, r)
	}))
	defer s.Close()
	if err := runRange(t.Context(), s.Client(), s.URL, "token", 7, 7, 0, ioDiscard{}); err != nil {
		t.Fatal(err)
	}
	if len(requestIDs) != 1 || requestIDs[0] != "range-7-7-batch-000001" {
		t.Fatalf("request IDs = %v", requestIDs)
	}
}

type ioDiscard struct{}

func (ioDiscard) Write(p []byte) (int, error) { return len(p), nil }
