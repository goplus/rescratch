package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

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
	if _, _, err := parseRange("1", "bad"); err == nil {
		t.Fatal("accepted invalid end")
	}
	if _, _, err := parseRange("+1", "2"); err == nil {
		t.Fatal("accepted non-canonical start")
	}
}

func TestRunRangeRejectsInvalidSettings(t *testing.T) {
	for _, tc := range []struct {
		start, end int64
		poll       time.Duration
	}{
		{0, 1, 0},
		{2, 1, 0},
		{1, 1, -time.Second},
	} {
		if err := runRange(t.Context(), http.DefaultClient, "http://127.0.0.1:1", "token", tc.start, tc.end, tc.poll, io.Discard); err == nil {
			t.Fatalf("accepted settings %+v", tc)
		}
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
			_ = json.NewEncoder(w).Encode(api.CollectionRunSummaryResponse{RunID: id.String(), Status: status, ConfiguredProjectCount: int64(len(batches)), CompleteCount: int64(len(batches))})
			return
		}
		http.NotFound(w, r)
	}))
	defer s.Close()
	var output bytes.Buffer
	if err := runRange(t.Context(), s.Client(), s.URL, token, 1, 2001, 0, &output); err != nil {
		t.Fatal(err)
	}
	if len(batches) != 3 {
		t.Fatalf("batch count = %d, want 3", len(batches))
	}
	if len(batches[0]) != 1000 || len(batches[1]) != 1000 || len(batches[2]) != 1 {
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
			_ = json.NewEncoder(w).Encode(api.CollectionRunSummaryResponse{RunID: id.String(), Status: "failed", ConfiguredProjectCount: 1000})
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

func TestRunRangeStopsWhenSucceededRunContainsFailedProjects(t *testing.T) {
	var posts int
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == api.ScheduleSubmissionsPath:
			_ = json.NewEncoder(w).Encode(api.SubmissionAttempt{Attempt: 1})
		case r.URL.Path == api.RunsPath && r.Method == http.MethodPost:
			posts++
			id := uuid.New()
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(api.Run{RunID: id, Status: "running", ProjectCount: 1000})
		case r.Method == http.MethodGet:
			id, _ := uuid.Parse(strings.TrimPrefix(r.URL.Path, api.RunsPath+"/"))
			_ = json.NewEncoder(w).Encode(api.CollectionRunSummaryResponse{
				RunID: id.String(), Status: "succeeded", ConfiguredProjectCount: 1000,
				CompleteCount: 970, PartialCount: 20, InaccessibleCount: 9, FailedCount: 1,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer s.Close()
	var output bytes.Buffer
	err := runRange(t.Context(), s.Client(), s.URL, "token", 1, 2001, 0, &output)
	if err == nil || posts != 1 || !strings.Contains(err.Error(), "1 failed projects") || !strings.Contains(output.String(), "inaccessible=9 failed=1") {
		t.Fatalf("error=%v posts=%d log=%s", err, posts, output.String())
	}
}

func TestWaitForRunAllowsInaccessibleProjects(t *testing.T) {
	id := uuid.New()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(api.CollectionRunSummaryResponse{
			RunID: id.String(), Status: "succeeded", ConfiguredProjectCount: 2, CompleteCount: 1, InaccessibleCount: 1,
		})
	}))
	defer s.Close()
	if err := waitForRun(t.Context(), s.Client(), s.URL, "token", id, 0, logForTest(), nextRangeBatch(1, 2, 1)); err != nil {
		t.Fatal(err)
	}
}

func TestSubmitRangeBatchFailures(t *testing.T) {
	batch := nextRangeBatch(1, 1, 1)
	for _, tc := range []struct {
		name       string
		failAction api.SubmissionAction
		runStatus  int
		runCode    string
		want       string
	}{
		{"register", api.SubmissionStart, 0, "", "register batch 1"},
		{"prepare", api.SubmissionSend, 0, "", "prepare batch 1"},
		{"known rejection", "", http.StatusBadRequest, "INVALID_ARGUMENT", "submit batch 1"},
		{"unknown rejection", "", http.StatusServiceUnavailable, "SYNC_UNAVAILABLE", "submit batch 1"},
		{"record accepted", api.SubmissionFinish, http.StatusAccepted, "", "record accepted batch 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var finishes []api.SubmissionUpdate
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == api.ScheduleSubmissionsPath {
					var update api.SubmissionUpdate
					if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
						t.Error(err)
						return
					}
					if update.Action == api.SubmissionFinish {
						finishes = append(finishes, update)
					}
					if update.Action == tc.failAction {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					_ = json.NewEncoder(w).Encode(api.SubmissionAttempt{Attempt: 1})
					return
				}
				if r.URL.Path == api.RunsPath {
					if tc.runStatus != 0 {
						w.WriteHeader(tc.runStatus)
					}
					if tc.runStatus >= 400 {
						_ = json.NewEncoder(w).Encode(api.ErrorResponse{Code: tc.runCode})
						return
					}
					_ = json.NewEncoder(w).Encode(api.Run{RunID: uuid.New(), Status: "running", ProjectCount: 1})
					return
				}
				http.NotFound(w, r)
			}))
			defer s.Close()
			logger := logForTest()
			_, err := submitRangeBatch(t.Context(), s.Client(), s.URL, "token", "request", 1, 1, batch, logger)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
			if tc.name == "known rejection" && (len(finishes) != 1 || finishes[0].Status != api.SubmissionFailed || finishes[0].ErrorCode != "INVALID_ARGUMENT") {
				t.Fatalf("known rejection finish = %+v", finishes)
			}
			if tc.name == "unknown rejection" && (len(finishes) != 1 || finishes[0].Status != api.SubmissionUnknown || finishes[0].ErrorCode != "SYNC_OUTCOME_UNCONFIRMED") {
				t.Fatalf("unknown rejection finish = %+v", finishes)
			}
			if tc.name == "prepare" && (len(finishes) != 1 || finishes[0].Status != api.SubmissionFailed || finishes[0].ErrorCode != "SUBMISSION_PREPARE_FAILED") {
				t.Fatalf("prepare failure finish = %+v", finishes)
			}
		})
	}
}

func TestSubmissionFailureRequiresClientErrorStatus(t *testing.T) {
	status, code := submissionFailure(&api.HTTPError{Status: http.StatusConflict, Code: "RUN_ACTIVE"})
	if status != api.SubmissionFailed || code != "RUN_ACTIVE" {
		t.Fatalf("client rejection = %s/%s", status, code)
	}
	status, code = submissionFailure(&api.HTTPError{Status: http.StatusServiceUnavailable, Code: "RUN_ACTIVE"})
	if status != api.SubmissionUnknown || code != "SYNC_OUTCOME_UNCONFIRMED" {
		t.Fatalf("server error = %s/%s", status, code)
	}
}

func TestSubmitRangeBatchReportsOutcomeWriteFailure(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == api.ScheduleSubmissionsPath {
			var update api.SubmissionUpdate
			if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
				t.Error(err)
				return
			}
			if update.Action == api.SubmissionFinish {
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(api.ErrorResponse{Code: "SYNC_UNAVAILABLE"})
				return
			}
			_ = json.NewEncoder(w).Encode(api.SubmissionAttempt{Attempt: 1})
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(api.ErrorResponse{Code: "INVALID_ARGUMENT"})
	}))
	defer s.Close()
	_, err := submitRangeBatch(t.Context(), s.Client(), s.URL, "token", "request", 1, 1, nextRangeBatch(1, 1, 1), logForTest())
	if err == nil || !strings.Contains(err.Error(), "INVALID_ARGUMENT") || !strings.Contains(err.Error(), "SYNC_UNAVAILABLE") {
		t.Fatalf("joined submission error = %v", err)
	}
}

func TestSubmitRangeBatchCancelledDuringPrepare(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var update api.SubmissionUpdate
		if err := json.NewDecoder(r.Body).Decode(&update); err != nil {
			t.Error(err)
			return
		}
		if update.Action == api.SubmissionSend {
			cancel()
			<-r.Context().Done()
			return
		}
		_ = json.NewEncoder(w).Encode(api.SubmissionAttempt{Attempt: 1})
	}))
	defer s.Close()
	_, err := submitRangeBatch(ctx, s.Client(), s.URL, "token", "request", 1, 1, nextRangeBatch(1, 1, 1), logForTest())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel error = %v", err)
	}
}

func TestWaitForRunTerminalAndErrorStates(t *testing.T) {
	id := uuid.New()
	for _, tc := range []struct {
		name, status string
		httpStatus   int
		want         string
	}{
		{"failed", "failed", http.StatusOK, "status failed"},
		{"cancelled", "cancelled", http.StatusOK, "status cancelled"},
		{"unknown", "paused", http.StatusOK, `unknown status "paused"`},
		{"query failure", "", http.StatusServiceUnavailable, "SYNC_UNAVAILABLE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.httpStatus)
				if tc.httpStatus != http.StatusOK {
					_ = json.NewEncoder(w).Encode(api.ErrorResponse{Code: "SYNC_UNAVAILABLE"})
					return
				}
				_ = json.NewEncoder(w).Encode(api.CollectionRunSummaryResponse{RunID: id.String(), Status: tc.status, ConfiguredProjectCount: 1})
			}))
			defer s.Close()
			err := waitForRun(t.Context(), s.Client(), s.URL, "token", id, 0, logForTest(), nextRangeBatch(1, 1, 1))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}

	ctx, cancel := context.WithCancel(t.Context())
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(api.CollectionRunSummaryResponse{RunID: id.String(), Status: "running", ConfiguredProjectCount: 1})
		cancel()
	}))
	defer s.Close()
	if err := waitForRun(ctx, s.Client(), s.URL, "token", id, time.Hour, logForTest(), nextRangeBatch(1, 1, 1)); !errors.Is(err, context.Canceled) {
		t.Fatalf("wait cancellation = %v", err)
	}
}

func TestWaitForRunRetriesTransientQueries(t *testing.T) {
	id := uuid.New()
	requests := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if requests == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(api.ErrorResponse{Code: "SYNC_UNAVAILABLE"})
			return
		}
		_ = json.NewEncoder(w).Encode(api.CollectionRunSummaryResponse{
			RunID: id.String(), Status: "succeeded", ConfiguredProjectCount: 1, CompleteCount: 1,
		})
	}))
	defer s.Close()
	if err := waitForRun(t.Context(), s.Client(), s.URL, "token", id, 0, logForTest(), nextRangeBatch(1, 1, 1)); err != nil || requests != 2 {
		t.Fatalf("transient query error = %v, requests = %d", err, requests)
	}

	requests = 0
	denied := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.WriteHeader(http.StatusForbidden)
		_ = json.NewEncoder(w).Encode(api.ErrorResponse{Code: "PERMISSION_DENIED"})
	}))
	defer denied.Close()
	err := waitForRun(t.Context(), denied.Client(), denied.URL, "token", id, 0, logForTest(), nextRangeBatch(1, 1, 1))
	if err == nil || requests != 1 {
		t.Fatalf("non-retryable query error = %v, requests = %d", err, requests)
	}
}

func TestWaitForRunStopsAfterRetryBudget(t *testing.T) {
	id := uuid.New()
	requests := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(api.ErrorResponse{Code: "SYNC_UNAVAILABLE"})
	}))
	defer s.Close()
	err := waitForRun(t.Context(), s.Client(), s.URL, "token", id, 0, logForTest(), nextRangeBatch(1, 1, 1))
	if err == nil || requests != rangePollMaxErrors+1 {
		t.Fatalf("retry budget error = %v, requests = %d", err, requests)
	}
}

func TestRetryableRunQuery(t *testing.T) {
	if !retryableRunQuery(errors.New("connection reset")) {
		t.Fatal("network error must be retryable")
	}
	for _, status := range []int{http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError} {
		if !retryableRunQuery(&api.HTTPError{Status: status}) {
			t.Fatalf("HTTP %d must be retryable", status)
		}
	}
	for _, status := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		if retryableRunQuery(&api.HTTPError{Status: status}) {
			t.Fatalf("HTTP %d must fail immediately", status)
		}
	}
}

func TestPollBackoffCapsAtThirtySeconds(t *testing.T) {
	if nextPollPeriod(0) != 0 || nextPollPeriod(2*time.Second) != 4*time.Second || nextPollPeriod(20*time.Second) != rangePollMaxPeriod || nextPollPeriod(time.Minute) != rangePollMaxPeriod {
		t.Fatal("unexpected polling backoff")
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
			_ = json.NewEncoder(w).Encode(api.CollectionRunSummaryResponse{RunID: id.String(), Status: "succeeded", ConfiguredProjectCount: 1, CompleteCount: 1})
			return
		}
		http.NotFound(w, r)
	}))
	defer s.Close()
	if err := runRange(t.Context(), s.Client(), s.URL, "token", 7, 7, 0, io.Discard); err != nil {
		t.Fatal(err)
	}
	if err := runRange(t.Context(), s.Client(), s.URL, "token", 7, 7, 0, io.Discard); err != nil {
		t.Fatal(err)
	}
	if len(requestIDs) != 2 || requestIDs[0] == requestIDs[1] {
		t.Fatalf("request IDs = %v", requestIDs)
	}
	for _, requestID := range requestIDs {
		value := strings.TrimSuffix(strings.TrimPrefix(requestID, "range-"), "-batch-000001")
		if _, err := uuid.Parse(value); err != nil {
			t.Fatalf("request ID %q has no execution UUID", requestID)
		}
	}
}

func logForTest() *log.Logger { return log.New(io.Discard, "", 0) }
