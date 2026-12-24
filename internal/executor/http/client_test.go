package executorhttp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	executorapi "github.com/goplus/rescratch/api/executor"
	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/executor"
)

func clientTarget(base string) schedulerapi.Target {
	return schedulerapi.Target{ExecutorID: "node", SessionID: "session", Endpoint: base}
}

func clientDispatch() schedulerapi.Dispatch {
	return schedulerapi.Dispatch{DispatchID: "dispatch", TaskID: "task", AttemptID: "attempt", LeaseID: "lease", TaskType: string(schedulerapi.ProjectMetadata), SessionID: "session", Payload: json.RawMessage(`{"ProjectIDs":[1]}`)}
}

func TestClientControlAndResultRequests(t *testing.T) {
	var sawFence, sawConfirm bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer client-token-123456" {
			t.Errorf("missing token")
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == executorapi.DispatchPath:
			_ = json.NewEncoder(w).Encode(executor.Run{DispatchID: "dispatch", TaskID: "task", AttemptID: "attempt", LeaseID: "lease", SessionID: "session", TaskType: schedulerapi.ProjectMetadata, State: executor.RunAccepted})
		case r.URL.Path == executorapi.DispatchPath+"/dispatch":
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(executorapi.ErrorResponse{Code: "DISPATCH_NOT_FOUND", Message: "missing"})
		case r.URL.Path == executorapi.FencePath:
			sawFence = true
			_ = json.NewEncoder(w).Encode(executorapi.FenceResult{FenceRequest: executorapi.FenceRequest{DispatchID: "dispatch", SessionID: "session"}, Disposition: schedulerapi.Rejected})
		case r.URL.Path == executorapi.HeartbeatPath:
			_ = json.NewEncoder(w).Encode(schedulerapi.ExecutorSnapshot{ExecutorID: "node", SessionID: "session", State: schedulerapi.ExecutorReady})
		case r.URL.Path == executorapi.ReportsPath:
			_ = json.NewEncoder(w).Encode([]schedulerapi.ExecutionReport{{DispatchID: "dispatch", Sequence: 2, SessionID: "session", State: schedulerapi.AttemptSucceeded}})
		case r.URL.Path == executorapi.ConfirmPath:
			sawConfirm = true
			var c executorapi.Confirmation
			_ = json.NewDecoder(r.Body).Decode(&c)
			_ = json.NewEncoder(w).Encode(c)
		case strings.HasPrefix(r.URL.Path, executorapi.ResultPath+"/"):
			_ = json.NewEncoder(w).Encode(d.ResultPage{TaskID: "task", Version: 1, Items: []d.MetadataResult{}})
		default:
			w.WriteHeader(http.StatusNotFound)
			_ = json.NewEncoder(w).Encode(executorapi.ErrorResponse{Code: "DISPATCH_NOT_FOUND", Message: "missing"})
		}
	}))
	defer server.Close()
	c := Client{BaseURL: server.URL, Token: "client-token-123456", HTTP: server.Client()}
	target := clientTarget(server.URL)
	if status, err := c.Dispatch(t.Context(), target, clientDispatch()); status != schedulerapi.Accepted || err != nil {
		t.Fatal(status, err)
	}
	if status, err := c.Inspect(t.Context(), target, "dispatch"); status != schedulerapi.Rejected || err != nil || !sawFence {
		t.Fatal(status, err, sawFence)
	}
	h, err := c.Heartbeat(t.Context())
	if err != nil || h.ExecutorID != "node" {
		t.Fatal(h, err)
	}
	reports, err := c.Reports(t.Context())
	if err != nil || len(reports) != 1 {
		t.Fatal(reports, err)
	}
	if err := c.Confirm(t.Context(), reports[0]); err != nil || !sawConfirm {
		t.Fatal(err, sawConfirm)
	}
	page, err := c.ReadResult(t.Context(), "result/ref", nil, 10)
	if err != nil || page.TaskID != "task" {
		t.Fatal(page, err)
	}
	cursor := d.Cursor("2")
	if _, err := c.ReadResult(t.Context(), "result/ref", &cursor, 0); err == nil {
		t.Fatal("accepted invalid page size")
	}
	if _, err := c.ReadResult(t.Context(), "", nil, 1); err == nil {
		t.Fatal("accepted empty result ref")
	}
}

func TestClientRejectsMismatchesAndConfiguration(t *testing.T) {
	if err := (Client{}).Validate(); err == nil {
		t.Fatal("accepted empty client")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(executor.Run{DispatchID: "other", TaskID: "task", AttemptID: "attempt", LeaseID: "lease", SessionID: "session", TaskType: schedulerapi.ProjectMetadata, State: executor.RunAccepted})
	}))
	defer server.Close()
	c := Client{BaseURL: server.URL, Token: "client-token-123456", HTTP: server.Client()}
	if _, err := c.Dispatch(context.Background(), schedulerapi.Target{Endpoint: server.URL}, clientDispatch()); err == nil {
		t.Fatal("accepted target without session")
	}
	if _, err := c.Dispatch(context.Background(), clientTarget(server.URL), clientDispatch()); err == nil {
		t.Fatal("accepted mismatched acknowledgement")
	}
	if _, err := c.ReadResult(context.Background(), "r", nil, 1001); err == nil {
		t.Fatal("accepted oversized page")
	}
}

func TestClientFinalReportAndInvalidReplies(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == executorapi.DispatchPath+"/dispatch" {
			_ = json.NewEncoder(w).Encode(executor.Run{DispatchID: "dispatch", TaskID: "task", AttemptID: "attempt", LeaseID: "lease", SessionID: "session", TaskType: schedulerapi.ProjectMetadata, State: executor.RunSucceeded, Sequence: 3, Result: executor.Result{ResultRef: "result/ref"}})
			return
		}
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(executorapi.ErrorResponse{Code: "UPSTREAM", Message: "temporary"})
	}))
	defer server.Close()
	c := Client{BaseURL: server.URL, Token: "client-token-123456", HTTP: server.Client()}
	r, err := c.FinalReport(t.Context(), clientTarget(server.URL), "dispatch")
	if err != nil || r == nil || r.ResultRef != "result/ref" || r.State != schedulerapi.AttemptSucceeded {
		t.Fatal(r, err)
	}
	if _, err := c.FinalReport(t.Context(), clientTarget(server.URL), "missing"); err == nil {
		t.Fatal("accepted bad executor status")
	}
	if _, err := c.Inspect(t.Context(), clientTarget(server.URL), "missing"); err == nil {
		t.Fatal("converted temporary failure to rejection")
	}
	if _, err := c.lookup(t.Context(), schedulerapi.Target{Endpoint: server.URL}, "dispatch"); err == nil {
		t.Fatal("accepted target without session")
	}
}

func TestClientRejectsInvalidResultPage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(d.ResultPage{TaskID: "", Version: 2, Items: []d.MetadataResult{{}}})
	}))
	defer server.Close()
	c := Client{BaseURL: server.URL, Token: "client-token-123456", HTTP: server.Client()}
	if _, err := c.ReadResult(t.Context(), "ref", nil, 1); !errors.Is(err, executor.ErrInvalidResult) {
		t.Fatal(err)
	}
}

func TestClientReconciliationBoundaries(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case executorapi.DispatchPath + "/running":
			json.NewEncoder(w).Encode(executor.Run{DispatchID: "running", SessionID: "session", State: executor.RunRunning})
		case executorapi.DispatchPath + "/missing":
			w.WriteHeader(404)
			json.NewEncoder(w).Encode(executorapi.ErrorResponse{Code: "DISPATCH_NOT_FOUND"})
		case executorapi.DispatchPath + "/bad":
			json.NewEncoder(w).Encode(executor.Run{DispatchID: "other"})
		case executorapi.FencePath, executorapi.ConfirmPath:
			json.NewEncoder(w).Encode(struct{}{})
		case executorapi.ResultPath + "/ref":
			if r.URL.Query().Get("cursor") != "17" {
				t.Error("缺少结果游标")
			}
			json.NewEncoder(w).Encode(d.ResultPage{TaskID: "task", Version: 1})
		default:
			w.WriteHeader(503)
		}
	}))
	defer server.Close()
	c := Client{BaseURL: server.URL, HTTP: server.Client(), Token: testToken}
	ctx := t.Context()
	target := clientTarget(server.URL)
	if got, err := c.Inspect(ctx, target, "running"); err != nil || got != schedulerapi.Accepted {
		t.Fatal(got, err)
	}
	if r, err := c.FinalReport(ctx, target, "running"); err != nil || r != nil {
		t.Fatal(r, err)
	}
	for _, id := range []string{"missing", "bad"} {
		if got, err := c.Inspect(ctx, target, id); err == nil || got != schedulerapi.Unknown {
			t.Fatal(got, err)
		}
	}
	if err := c.Confirm(ctx, schedulerapi.ExecutionReport{DispatchID: "a", Sequence: 1}); err == nil {
		t.Fatal("接受错配的确认")
	}
	if _, err := c.ReadResult(ctx, "ref", new(d.Cursor("17")), 1); err != nil {
		t.Fatal(err)
	}
	if got, err := c.Dispatch(ctx, target, clientDispatch()); got != schedulerapi.Unknown || err == nil {
		t.Fatal(got, err)
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := c.Confirm(ctx, schedulerapi.ExecutionReport{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := (Client{}).Heartbeat(ctx); err == nil {
		t.Fatal("接受未配置的客户端")
	}
}
