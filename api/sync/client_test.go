package syncapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
)

func TestServiceURL(t *testing.T) {
	for _, raw := range []string{"https://git.internal", "http://git.internal", "http://10.0.0.10:8091", "http://127.0.0.1:8091/", "http://[::1]:8091"} {
		if _, err := ServiceURL(raw); err != nil {
			t.Errorf("%s: %v", raw, err)
		}
	}
	for _, raw := range []string{"ftp://git.internal", "http://u:p@git.internal", "https://u:p@git.internal", "https://git.internal/subpath", "https://git.internal/?q=1", "https://git.internal/#frag"} {
		if _, err := ServiceURL(raw); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}

func TestSubmitResponse(t *testing.T) {
	id := uuid.New()
	for _, status := range []int{http.StatusOK, http.StatusAccepted, http.StatusConflict} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != RunsPath || r.Header.Get("Authorization") != "Bearer scheduler" || r.Header.Get("Content-Type") != "application/json" {
					t.Errorf("unexpected submission: %s %s", r.Method, r.URL.Path)
				}
				var in SubmitRequest
				if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.ClientRequestID != "repeat" || len(in.ProjectIDs) != 1 || in.ProjectIDs[0] != 101 {
					t.Errorf("bad submitted request: %+v, %v", in, err)
				}
				w.WriteHeader(status)
				if status == http.StatusConflict {
					fmt.Fprint(w, `{"code":"REQUEST_MISMATCH","requestId":"r1"}`)
					return
				}
				_ = json.NewEncoder(w).Encode(Run{RunID: id, Status: "running", ProjectCount: 1, ResultsPath: RunsPath + "/" + id.String() + "/results"})
			}))
			defer s.Close()
			run, err := Submit(t.Context(), s.Client(), s.URL, "scheduler", SubmitRequest{ClientRequestID: "repeat", ProjectIDs: []int64{101}})
			if status == http.StatusConflict {
				if err == nil || !strings.Contains(err.Error(), "REQUEST_MISMATCH") || !strings.Contains(err.Error(), "r1") {
					t.Fatalf("expected Sync conflict code and request ID: %v", err)
				}
				return
			}
			if err != nil || run.RunID != id || run.ProjectCount != 1 {
				t.Fatalf("unexpected acknowledgement: %+v, %v", run, err)
			}
		})
	}
}

func TestGetRunResponse(t *testing.T) {
	id := uuid.New()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != RunPath(id) || r.Header.Get("Authorization") != "Bearer scheduler" {
			t.Errorf("unexpected run query: %s %s", r.Method, r.URL.Path)
		}
		_ = json.NewEncoder(w).Encode(CollectionRunSummaryResponse{
			RunID: id.String(), Status: "succeeded", ConfiguredProjectCount: 3, CompleteCount: 2, InaccessibleCount: 1,
		})
	}))
	defer s.Close()
	run, err := GetRun(t.Context(), s.Client(), s.URL, "scheduler", id)
	if err != nil || run.RunID != id.String() || run.Status != "succeeded" || run.ConfiguredProjectCount != 3 || run.CompleteCount != 2 || run.InaccessibleCount != 1 {
		t.Fatalf("unexpected run response: %+v, %v", run, err)
	}
}

func TestGetRunRejectsInvalidResponses(t *testing.T) {
	id := uuid.New()
	for _, tc := range []struct {
		name   string
		status int
		body   string
		code   string
	}{
		{"service error", http.StatusServiceUnavailable, `{"code":"SYNC_UNAVAILABLE","requestId":"query-1"}`, "SYNC_UNAVAILABLE"},
		{"different run", http.StatusOK, `{"runId":"` + uuid.NewString() + `","status":"succeeded","configuredProjectCount":1}`, "different runId"},
		{"malformed body", http.StatusOK, `{"runId":`, "unexpected EOF"},
		{"trailing body", http.StatusOK, `{"runId":"` + id.String() + `","status":"succeeded","configuredProjectCount":1}{}`, "invalid Sync response body"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer s.Close()
			_, err := GetRun(t.Context(), s.Client(), s.URL, "scheduler", id)
			if err == nil || !strings.Contains(err.Error(), tc.code) {
				t.Fatalf("GetRun error = %v, want %q", err, tc.code)
			}
		})
	}
	if _, err := GetRun(t.Context(), nil, "http://127.0.0.1:1", "", id); err == nil || !strings.Contains(err.Error(), "missing scheduler") {
		t.Fatalf("missing client error = %v", err)
	}
	if _, err := GetRun(t.Context(), http.DefaultClient, "ftp://remote.invalid", "scheduler", id); err == nil || !strings.Contains(err.Error(), "private service") {
		t.Fatalf("invalid service URL error = %v", err)
	}
}

func TestSubmitRejectsRedirect(t *testing.T) {
	destination := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("client followed a redirect with a private scheduler request")
	}))
	defer destination.Close()
	start := httptest.NewServer(http.RedirectHandler(destination.URL, http.StatusTemporaryRedirect))
	defer start.Close()
	_, err := Submit(t.Context(), start.Client(), start.URL, "scheduler", SubmitRequest{})
	if err == nil || !strings.Contains(err.Error(), "HTTP 307") {
		t.Fatalf("expected redirect to be rejected: %v", err)
	}
}

func TestSubmitDoesNotAcknowledgeFailedResponses(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
	}{
		{http.StatusAccepted, `{"runId":`},
		{http.StatusServiceUnavailable, `{"runId":"` + uuid.NewString() + `","status":"running"}`},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer s.Close()
			got, err := Submit(t.Context(), s.Client(), s.URL, "scheduler", SubmitRequest{ClientRequestID: "same-on-retry", Source: "fixed", ProjectIDs: []int64{1}})
			if err == nil || got.RunID != uuid.Nil {
				t.Fatalf("unexpected acknowledgement %+v, error %v", got, err)
			}
		})
	}
}
