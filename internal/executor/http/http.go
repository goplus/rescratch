// Package executorhttp 处理执行器私有接口的任务派发、状态查询和结果读取。
package executorhttp

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/google/uuid"
	executorapi "github.com/goplus/rescratch/api/executor"
	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/history"
)

// Service 由采集入口装配。调度令牌可提交和查询，只读令牌只能查询。
type Service struct {
	PullOnly      bool
	Control       *Control          // 常驻模式的心跳、结果分页与报告确认
	Runtime       *executor.Runtime // 执行记录和任务处理器
	ScheduleToken string            // 必填的调度令牌
	ReaderToken   string            // 可选的只读令牌，留空时关闭只读身份
	Workers       int               // 并行执行上限，必须为正
	History       *history.Service  // 执行历史只读接口
}

// Handler 持有服务生命周期内的后台任务，退出前调用 Shutdown。
type Handler struct {
	pullOnly         bool
	control          *Control
	runtime          *executor.Runtime
	schedule, reader [32]byte
	hasReader        bool
	workers          *executor.Workers
	history          *history.Service
}

// NewHandler 启动前校验依赖，避免首次查询时才发现缺少存储或权限配置有误。
func NewHandler(ctx context.Context, s Service) (*Handler, error) {
	if (s.Control != nil && (s.Control.ResultPage == nil || !s.PullOnly && (s.Control.Heartbeat == nil || s.Control.Reports == nil))) || s.Runtime == nil || s.Runtime.Store == nil || s.Workers < 1 || !validToken(s.ScheduleToken) ||
		(s.ReaderToken != "" && (!validToken(s.ReaderToken) || s.ReaderToken == s.ScheduleToken)) {
		if s.ReaderToken != "" && s.ReaderToken == s.ScheduleToken {
			return nil, errors.New("invalid Executor service tokens")
		}
		return nil, errors.New("invalid Executor HTTP settings")
	}
	return &Handler{pullOnly: s.PullOnly,
		control: s.Control, runtime: s.Runtime, workers: executor.NewWorkers(ctx, s.Workers), history: s.History,
		schedule: sha256.Sum256([]byte(s.ScheduleToken)), reader: sha256.Sum256([]byte(s.ReaderToken)),
		hasReader: s.ReaderToken != "",
	}, nil
}

// Active 包含借用的执行位和恢复中的任务。
func (h *Handler) Active() int { return h.workers.Active() }

// AcceptPulled 与恢复流程共享同一组执行位。
func (h *Handler) AcceptPulled(ctx context.Context, d schedulerapi.Dispatch) error {
	_, err := h.workers.Dispatch(ctx, h.runtime, d)
	return err
}

// Shutdown 停止接收新派发，取消后台采集并在调用方给定的期限内等待写入结束。
func (h *Handler) Shutdown(ctx context.Context) error { return h.workers.Shutdown(ctx) }

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Request-ID", uuid.NewString())
	scheduler, ok := h.authorize(r)
	if !ok {
		w.Header().Set("WWW-Authenticate", "Bearer")
		writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "valid service token required")
		return
	}
	path := r.URL.Path
	if strings.HasPrefix(path, executorapi.HistoryRunsPath) || path == executorapi.HistoryCollectionResultsPath {
		if !scheduler && (!h.hasReader || !h.readerAuthorized(r)) {
			writeError(w, http.StatusForbidden, "PERMISSION_DENIED", "executor reader permission required")
			return
		}
		if !scheduler && r.Method != http.MethodGet {
			writeError(w, http.StatusForbidden, "PERMISSION_DENIED", "executor reader permission required")
			return
		}
		h.historyRequest(w, r)
		return
	}
	switch {
	case h.pullOnly && (path == executorapi.DispatchPath || path == executorapi.FencePath || path == executorapi.HeartbeatPath || path == executorapi.ReportsPath || path == executorapi.ConfirmPath):
		http.NotFound(w, r)
	case path == executorapi.FencePath || path == executorapi.HeartbeatPath || path == executorapi.ReportsPath || path == executorapi.ConfirmPath:
		h.controlRequest(w, r, scheduler)
	case path == executorapi.DispatchPath:
		if !allow(w, r, http.MethodPost) {
			return
		}
		if !scheduler {
			writeError(w, http.StatusForbidden, "PERMISSION_DENIED", "scheduler permission required")
			return
		}
		h.dispatch(w, r)
	case strings.HasPrefix(path, executorapi.DispatchPath+"/"):
		if !allow(w, r, http.MethodGet) {
			return
		}
		id := strings.TrimPrefix(path, executorapi.DispatchPath+"/")
		run, found, err := h.runtime.Store.Get(r.Context(), id)
		if err != nil {
			storeError(w)
		} else if !found {
			writeError(w, http.StatusNotFound, "DISPATCH_NOT_FOUND", "dispatch not found")
		} else {
			writeJSON(w, http.StatusOK, run)
		}
	case path == executorapi.ResultPath || strings.HasPrefix(path, executorapi.ResultPath+"/"):
		if !allow(w, r, http.MethodGet) {
			return
		}
		// 引用本身允许包含斜杠，保留整个后缀。
		ref, _ := strings.CutPrefix(path, executorapi.ResultPath+"/")
		if strings.TrimSpace(ref) == "" {
			writeError(w, http.StatusNotFound, "RESULT_NOT_FOUND", "result not found")
			return
		}
		run, found, err := h.runtime.Store.FindResult(r.Context(), ref)
		if err != nil {
			storeError(w)
		} else if !found {
			writeError(w, http.StatusNotFound, "RESULT_NOT_FOUND", "result not found")
		} else if r.URL.Query().Has("limit") || r.URL.Query().Has("cursor") {
			h.page(w, r, run)
		} else {
			writeJSON(w, http.StatusOK, run.Result)
		}
	default:
		writeError(w, http.StatusNotFound, "ROUTE_NOT_FOUND", "route not found")
	}
}

func allow(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method == method {
		return true
	}
	w.Header().Set("Allow", method)
	writeError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
	return false
}

func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		writeError(w, http.StatusUnsupportedMediaType, "UNSUPPORTED_MEDIA_TYPE", "application/json required")
		return false
	}
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20))
	decoder.DisallowUnknownFields()
	if decoder.Decode(v) != nil || decoder.Decode(new(json.RawMessage)) != io.EOF {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid request JSON")
		return false
	}
	return true
}

func (h *Handler) dispatch(w http.ResponseWriter, r *http.Request) {
	var d schedulerapi.Dispatch
	if !decodeBody(w, r, &d) {
		return
	}
	run, err := h.workers.Dispatch(r.Context(), h.runtime, d)
	switch {
	case err == nil:
		status := http.StatusOK
		if run.State == executor.RunAccepted || run.State == executor.RunRunning {
			status = http.StatusAccepted
		}
		writeJSON(w, status, run)
	case errors.Is(err, executor.ErrDispatchConflict):
		writeError(w, http.StatusConflict, "DISPATCH_CONFLICT", "dispatch identity conflict")
	case errors.Is(err, executor.ErrDispatchExpired):
		writeError(w, http.StatusUnprocessableEntity, "DISPATCH_EXPIRED", "dispatch deadline or lease expired")
	case errors.Is(err, executor.ErrInvalidDispatch), errors.Is(err, executor.ErrHandlerMissing):
		writeError(w, http.StatusUnprocessableEntity, "INVALID_DISPATCH", "invalid dispatch or unsupported task type")
	case errors.Is(err, executor.ErrBusy):
		writeError(w, http.StatusServiceUnavailable, "EXECUTOR_BUSY", "executor is busy or shutting down")
	default:
		storeError(w)
	}
}

func validToken(token string) bool {
	return len(token) >= 16 && len(token) <= 4096 && !strings.ContainsAny(token, " \t\r\n")
}

func (h *Handler) authorize(r *http.Request) (scheduler, authorized bool) {
	if len(r.Header.Values("Authorization")) != 1 {
		return false, false
	}
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || !validToken(token) {
		return false, false
	}
	digest := sha256.Sum256([]byte(token))
	scheduler = subtle.ConstantTimeCompare(digest[:], h.schedule[:]) == 1
	reader := h.hasReader && subtle.ConstantTimeCompare(digest[:], h.reader[:]) == 1
	return scheduler, scheduler || reader
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func storeError(w http.ResponseWriter) {
	writeError(w, http.StatusServiceUnavailable, "EXECUTOR_STORE_UNAVAILABLE", "executor store unavailable")
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, executorapi.ErrorResponse{Code: code, Message: message, RequestID: w.Header().Get("X-Request-ID")})
}
