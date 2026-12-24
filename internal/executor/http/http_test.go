package executorhttp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/executor"
	executorapi "github.com/goplus/rescratch/api/executor"
	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
)

const (
	testToken = "executor-test-token-123"
	readToken = "executor-read-only-123"
)

func testHandler(t *testing.T, store executor.Store, ops handler.Operations) *Handler {
	t.Helper()
	rt := &executor.Runtime{Store: store, Handlers: handler.Registry(ops)}
	h, err := NewHandler(t.Context(), Service{Runtime: rt, ScheduleToken: testToken, ReaderToken: readToken, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := h.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return h
}

func dispatch() schedulerapi.Dispatch {
	return schedulerapi.Dispatch{
		DispatchID: "d7", TaskID: "t7", AttemptID: "a7", LeaseID: "l7",
		TaskType: string(schedulerapi.ProjectMetadata), Payload: json.RawMessage(`{"ProjectIDs":[7]}`),
	}
}

func mustJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(raw)
}

func request(t *testing.T, h http.Handler, method, path, token, body string, want int) *httptest.ResponseRecorder {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != want || rec.Header().Get("X-Request-ID") == "" || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("%s %s 返回 %d，期望 %d，内容 %s", method, path, rec.Code, want, rec.Body.String())
	}
	return rec
}

func checkError(t *testing.T, rec *httptest.ResponseRecorder, code string) {
	t.Helper()
	var e api.ErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &e); err != nil || e.Code != code || e.Message == "" || e.RequestID != rec.Header().Get("X-Request-ID") ||
		strings.Contains(rec.Body.String(), "private failure") {
		t.Fatalf("错误响应不符合约定: %s, %v", rec.Body, err)
	}
}

func waitRun(t *testing.T, h http.Handler, state executor.RunState) executor.Run {
	t.Helper()
	var run executor.Run
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		rec := request(t, h, "GET", api.DispatchPath+"/d7", readToken, "", 200)
		run = executor.Run{}
		if err := json.Unmarshal(rec.Body.Bytes(), &run); err != nil {
			t.Fatal(err)
		}
		if run.State == state {
			return run
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("未到达预期状态 %s，当前记录 %+v", state, run)
	return run
}

// 真正的网络请求在响应后会取消上下文。用阻塞的采集操作验证先受理、后执行。
func TestDispatchInspectAndResult(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32
	h := testHandler(t, executor.NewMemoryStore(), handler.Operations{
		Metadata: func(ctx context.Context, _ handler.ProjectMetadataPayload, p executor.Progress) (executor.Result, error) {
			if calls.Add(1) == 1 {
				close(started)
			}
			select {
			case <-ctx.Done():
				return executor.Result{}, ctx.Err()
			case <-release:
				return executor.Result{ResultRef: "result/meta-1", Facts: json.RawMessage(`{"changed":true}`)}, nil
			}
		},
	})
	server := httptest.NewServer(h)
	defer server.Close()
	d := dispatch()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", server.URL+api.DispatchPath, strings.NewReader(mustJSON(d)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testToken)
	req.Header.Set("Content-Type", "application/json")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var run executor.Run
	if err := json.NewDecoder(resp.Body).Decode(&run); err != nil || resp.StatusCode != 202 || run.State != executor.RunAccepted || run.Sequence != 1 {
		t.Fatalf("受理失败: %+v, %v", run, err)
	}
	cancel()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("后台任务未启动")
	}
	waitRun(t, h, executor.RunRunning)
	request(t, h, "POST", api.DispatchPath, testToken, mustJSON(d), 202)
	conflict := d
	conflict.TaskID = "another"
	checkError(t, request(t, h, "POST", api.DispatchPath, testToken, mustJSON(conflict), 409), "DISPATCH_CONFLICT")
	other := d
	other.DispatchID = "busy"
	checkError(t, request(t, h, "POST", api.DispatchPath, testToken, mustJSON(other), 503), "EXECUTOR_BUSY")
	request(t, h, "GET", api.DispatchPath+"/busy", testToken, "", 404)
	close(release)
	waitRun(t, h, executor.RunSucceeded)
	request(t, h, "POST", api.DispatchPath, testToken, mustJSON(d), 200)
	rec := request(t, h, "GET", api.ResultPath+"/result/meta-1", readToken, "", 200)
	var result executor.Result
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || result.ResultRef != "result/meta-1" || calls.Load() != 1 {
		t.Fatalf("结果或调用次数异常: %+v, %v, %d", result, err, calls.Load())
	}
}

func TestHandlerSettings(t *testing.T) {
	rt := &executor.Runtime{Store: executor.NewMemoryStore()}
	for _, s := range []Service{
		{ScheduleToken: testToken, Workers: 1},
		{Runtime: &executor.Runtime{}, ScheduleToken: testToken, Workers: 1},
		{Runtime: rt, ScheduleToken: testToken, Workers: 0},
		{Runtime: rt, ScheduleToken: "short", Workers: 1},
		{Runtime: rt, ScheduleToken: testToken, ReaderToken: "short", Workers: 1},
		{Runtime: rt, ScheduleToken: testToken, ReaderToken: testToken, Workers: 1},
	} {
		if _, err := NewHandler(t.Context(), s); err == nil {
			t.Fatal("错误的启动配置被接受")
		}
	}
	h, err := NewHandler(t.Context(), Service{Runtime: rt, ScheduleToken: testToken, Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	request(t, h, "GET", api.DispatchPath+"/d7", readToken, "", 401)
	request(t, h, "GET", api.DispatchPath+"/d7", testToken, "", 404)
}

func TestErrorsAndPermissions(t *testing.T) {
	h := testHandler(t, executor.NewMemoryStore(), handler.Operations{})
	d := dispatch()
	expired := d
	expired.Deadline = new(time.Unix(10, 0))
	bad := d
	bad.TaskType = "unsupported"
	for _, tc := range []struct {
		method, path, token, body string
		status                    int
		code, allow               string
	}{
		{"GET", api.DispatchPath, "", "", 401, "UNAUTHENTICATED", ""},
		{"GET", api.DispatchPath, "short", "", 401, "UNAUTHENTICATED", ""},
		{"GET", api.DispatchPath, "invalid-token-1234567", "", 401, "UNAUTHENTICATED", ""},
		{"POST", api.DispatchPath, readToken, mustJSON(d), 403, "PERMISSION_DENIED", ""},
		{"GET", api.DispatchPath, testToken, "", 405, "METHOD_NOT_ALLOWED", "POST"},
		{"DELETE", api.DispatchPath + "/d7", testToken, "", 405, "METHOD_NOT_ALLOWED", "GET"},
		{"POST", api.ResultPath, readToken, "", 405, "METHOD_NOT_ALLOWED", "GET"},
		{"GET", "/other", testToken, "", 404, "ROUTE_NOT_FOUND", ""},
		{"GET", api.DispatchPath + "/d7", readToken, "", 404, "DISPATCH_NOT_FOUND", ""},
		{"GET", api.ResultPath, readToken, "", 404, "RESULT_NOT_FOUND", ""},
		{"GET", api.ResultPath + "/", readToken, "", 404, "RESULT_NOT_FOUND", ""},
		{"GET", api.ResultPath + "/%20", readToken, "", 404, "RESULT_NOT_FOUND", ""},
		{"GET", api.ResultPath + "/unknown", readToken, "", 404, "RESULT_NOT_FOUND", ""},
		{"POST", api.DispatchPath, testToken, "{", 400, "INVALID_ARGUMENT", ""},
		{"POST", api.DispatchPath, testToken, mustJSON(d) + "garbage", 400, "INVALID_ARGUMENT", ""},
		{"POST", api.DispatchPath, testToken, mustJSON(d) + "{}", 400, "INVALID_ARGUMENT", ""},
		{"POST", api.DispatchPath, testToken, `{"unknown":7}`, 400, "INVALID_ARGUMENT", ""},
		{"POST", api.DispatchPath, testToken, "{}", 422, "INVALID_DISPATCH", ""},
		{"POST", api.DispatchPath, testToken, mustJSON(expired), 422, "DISPATCH_EXPIRED", ""},
		{"POST", api.DispatchPath, testToken, mustJSON(bad), 422, "INVALID_DISPATCH", ""},
	} {
		rec := request(t, h, tc.method, tc.path, tc.token, tc.body, tc.status)
		checkError(t, rec, tc.code)
		if rec.Header().Get("Allow") != tc.allow || tc.status == 401 && rec.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatal(rec.Header())
		}
	}
	req := httptest.NewRequest("POST", api.DispatchPath, nil)
	req.Header.Add("Authorization", "Bearer "+testToken)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	checkError(t, rec, "UNSUPPORTED_MEDIA_TYPE")
	req.Header.Add("Authorization", "Bearer "+readToken)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	checkError(t, rec, "UNAUTHENTICATED")
}

type brokenStore struct{ executor.Store }

func (brokenStore) Get(context.Context, string) (executor.Run, bool, error) {
	return executor.Run{}, false, errors.New("private failure")
}

func (brokenStore) FindResult(context.Context, string) (executor.Run, bool, error) {
	return executor.Run{}, false, io.ErrUnexpectedEOF
}

func TestStoreErrors(t *testing.T) {
	h := testHandler(t, brokenStore{}, handler.Operations{})
	checkError(t, request(t, h, "GET", api.DispatchPath+"/d7", readToken, "", 503), "EXECUTOR_STORE_UNAVAILABLE")
	checkError(t, request(t, h, "GET", api.ResultPath+"/ref", readToken, "", 503), "EXECUTOR_STORE_UNAVAILABLE")
	checkError(t, request(t, h, "POST", api.DispatchPath, testToken, mustJSON(dispatch()), 503), "EXECUTOR_STORE_UNAVAILABLE")
}

// 阶段引用不能当成最终结果。缺少最终引用时，派发和重投均应返回同一失败记录。
func TestDispatchWithoutFinalResultRef(t *testing.T) {
	saved, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	h := testHandler(t, executor.NewMemoryStore(), handler.Operations{
		Metadata: func(ctx context.Context, _ handler.ProjectMetadataPayload, p executor.Progress) (executor.Result, error) {
			calls.Add(1)
			if err := p.Save(executor.Result{
				ResultRef: "stage/7", Checkpoint: json.RawMessage(`{"item":7}`), CheckpointVersion: 1,
				ActualUsage: schedulerapi.ResourceVector{schedulerapi.HTTPRequests: 1},
			}); err != nil {
				return executor.Result{}, err
			}
			close(saved)
			select {
			case <-ctx.Done():
				return executor.Result{}, ctx.Err()
			case <-release:
				return executor.Result{}, nil
			}
		},
	})
	body := mustJSON(dispatch())
	request(t, h, "POST", api.DispatchPath, testToken, body, 202)
	select {
	case <-saved:
	case <-time.After(3 * time.Second):
		t.Fatal("未保存阶段进度")
	}
	request(t, h, "GET", api.ResultPath+"/stage/7", readToken, "", 404)
	close(release)
	run := waitRun(t, h, executor.RunFailed)
	if run.ErrorCode != "INVALID_RESULT" || run.Result.ResultRef != "" || run.CheckpointVersion != 1 ||
		run.Result.ActualUsage[schedulerapi.HTTPRequests] != 1 {
		t.Fatalf("缺失最终引用时未保留失败状态和进度: %+v", run)
	}
	first := request(t, h, "POST", api.DispatchPath, testToken, body, 200)
	if request(t, h, "POST", api.DispatchPath, testToken, body, 200).Body.String() != first.Body.String() || calls.Load() != 1 {
		t.Fatal("重复派发未重放原记录")
	}
	request(t, h, "GET", api.ResultPath+"/stage/7", readToken, "", 404)
}

type controlReports struct {
	quarantined bool
	fenced      schedulerapi.Disposition
	pending     []schedulerapi.ExecutionReport
	confirmID   string
	confirmSeq  int64
	err         error
}

func (r *controlReports) Fence(context.Context, string, string) (schedulerapi.Disposition, error) {
	if r.err != nil {
		return schedulerapi.Unknown, r.err
	}
	return r.fenced, nil
}
func (r *controlReports) PendingReports(context.Context) ([]schedulerapi.ExecutionReport, error) {
	return r.pending, r.err
}
func (r *controlReports) QuarantineReport(_ context.Context, id string, seq int64) error {
	r.quarantined = true
	r.confirmID, r.confirmSeq = id, seq
	return r.err
}
func (r *controlReports) ConfirmReport(_ context.Context, id string, seq int64) error {
	r.confirmID, r.confirmSeq = id, seq
	return r.err
}

func TestControlRoutesAndResultPaging(t *testing.T) {
	reports := &controlReports{fenced: schedulerapi.Rejected, pending: []schedulerapi.ExecutionReport{{DispatchID: "report", Sequence: 4, State: schedulerapi.AttemptSucceeded}}}
	var heartbeatCalls int
	rt := &executor.Runtime{Store: executor.NewMemoryStore(), Handlers: handler.Registry(handler.Operations{
		Metadata: func(context.Context, handler.ProjectMetadataPayload, executor.Progress) (executor.Result, error) {
			return executor.Result{ResultRef: "page/ref", Facts: json.RawMessage(`{"ok":true}`)}, nil
		},
	})}
	h, err := NewHandler(t.Context(), Service{Runtime: rt, ScheduleToken: testToken, ReaderToken: readToken, Workers: 1, Control: &Control{
		Heartbeat: func(context.Context, int) schedulerapi.ExecutorSnapshot {
			heartbeatCalls++
			return schedulerapi.ExecutorSnapshot{ExecutorID: "node", SessionID: "s", State: schedulerapi.ExecutorReady}
		},
		Reports: reports, ResultPage: func(context.Context, executor.Run, int64, int) (d.ResultPage, error) {
			return d.ResultPage{TaskID: "task", Version: 1}, nil
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown(context.Background())
	request(t, h, http.MethodGet, executorapi.HeartbeatPath, testToken, "", 200)
	request(t, h, http.MethodGet, executorapi.ReportsPath, testToken, "", 200)
	request(t, h, http.MethodPost, executorapi.ConfirmPath, testToken, `{"dispatch_id":"report","sequence":4}`, 200)
	if reports.confirmID != "report" || reports.confirmSeq != 4 || heartbeatCalls != 1 {
		t.Fatal(reports, heartbeatCalls)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	client := Client{BaseURL: server.URL, HTTP: server.Client(), Token: testToken}
	if err := client.Quarantine(t.Context(), reports.pending[0]); err != nil || !reports.quarantined || reports.confirmSeq != 4 {
		t.Fatal(err, reports)
	}
	request(t, h, "POST", api.ConfirmPath, readToken, `{"dispatch_id":"report","sequence":4,"quarantine":true}`, 403)
	request(t, h, http.MethodPost, executorapi.FencePath, testToken, `{"dispatch_id":"x","session_id":"s"}`, 200)
	request(t, h, http.MethodGet, executorapi.FencePath, testToken, "", 405)
	// 先产生一个终态记录，随后走真实结果查找和分页入口。
	d := dispatch()
	d.DispatchID = "page-dispatch"
	d.TaskID = "page-task"
	d.AttemptID = "page-attempt"
	d.LeaseID = "page-lease"
	d.SessionID = "s"
	request(t, h, http.MethodPost, executorapi.DispatchPath, testToken, mustJSON(d), 202)
	waitFor := time.Now().Add(2 * time.Second)
	for time.Now().Before(waitFor) {
		rec := request(t, h, http.MethodGet, executorapi.DispatchPath+"/page-dispatch", readToken, "", 200)
		var run executor.Run
		_ = json.Unmarshal(rec.Body.Bytes(), &run)
		if run.State == executor.RunSucceeded {
			break
		}
		time.Sleep(time.Millisecond)
	}
	request(t, h, http.MethodGet, executorapi.ResultPath+"/page/ref?limit=1", readToken, "", 200)
	request(t, h, http.MethodGet, executorapi.ResultPath+"/page/ref?limit=1&cursor=0", readToken, "", 400)
	request(t, h, http.MethodGet, executorapi.ResultPath+"/page/ref?limit=0", readToken, "", 400)
}

func TestControlFailures(t *testing.T) {
	h := testHandler(t, executor.NewMemoryStore(), handler.Operations{})
	request(t, h, "GET", api.ReportsPath, testToken, "", 404)
	reports := &controlReports{}
	h.control = &Control{Reports: reports}
	for _, path := range []string{api.FencePath, api.ConfirmPath, api.ReportsPath, api.HeartbeatPath} {
		request(t, h, "GET", path, readToken, "", 403)
		request(t, h, "DELETE", path, testToken, "", 405)
	}
	for _, path := range []string{api.FencePath, api.ConfirmPath} {
		request(t, h, "POST", path, testToken, "{", 400)
		reports.err = io.ErrUnexpectedEOF
		request(t, h, "POST", path, testToken, "{}", 503)
	}
	request(t, h, "GET", api.ReportsPath, testToken, "", 503)
	reports.err = executor.ErrStaleRun
	checkError(t, request(t, h, "POST", api.ConfirmPath, testToken, "{}", 409), "REPORT_MISMATCH")
	reports.err = executor.ErrInvalidDispatch
	request(t, h, "POST", api.FencePath, testToken, "{}", 422)
	reports.err = executor.ErrDispatchConflict
	request(t, h, "POST", api.FencePath, testToken, "{}", 409)
	for _, tc := range []struct {
		err    error
		status int
	}{{executor.ErrInvalidResult, 422}, {io.ErrUnexpectedEOF, 503}} {
		h.control.ResultPage = func(_ context.Context, _ executor.Run, after int64, limit int) (d.ResultPage, error) {
			if after != 2 || limit != 1 {
				t.Fatal(after, limit)
			}
			return d.ResultPage{}, tc.err
		}
		rec := httptest.NewRecorder()
		h.page(rec, httptest.NewRequest("GET", "/?cursor=2&limit=1", nil), executor.Run{})
		if rec.Code != tc.status {
			t.Fatal(rec.Code)
		}
	}
}
