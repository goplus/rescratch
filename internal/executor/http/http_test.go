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
	schedulerapi "github.com/goplus/rescratch/api/scheduler"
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
