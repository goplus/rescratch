package executorhttp

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	api "github.com/goplus/rescratch/api/executor"
	scheduler "github.com/goplus/rescratch/api/scheduler"
	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/executor"
)

// Control 只由常驻执行器装配。报告和逐项明细分别为调度器与发现侧提供。
type Control struct {
	Heartbeat func(context.Context, int) scheduler.ExecutorSnapshot // 进程标识和实测负载
	Reports   interface {
		Fence(context.Context, string, string) (scheduler.Disposition, error)
		PendingReports(context.Context) ([]scheduler.ExecutionReport, error)
		ConfirmReport(context.Context, string, int64) error
		QuarantineReport(context.Context, string, int64) error
	}
	ResultPage func(context.Context, executor.Run, int64, int) (d.ResultPage, error) // 由站点解释逐项结果
}

func (h *Handler) controlRequest(w http.ResponseWriter, r *http.Request, authorized bool) {
	if h.control == nil {
		writeError(w, 404, "ROUTE_NOT_FOUND", "route not found")
		return
	}
	// 心跳、报告、确认和封存会改变 Core 看到的执行状态，只允许调度令牌。
	// 只读令牌仅用于查询派发状态和最终结果，不能借此确认或封存派发。
	if !authorized {
		writeError(w, 403, "PERMISSION_DENIED", "scheduler permission required")
		return
	}
	if r.URL.Path == api.FencePath {
		if !allow(w, r, http.MethodPost) {
			return
		}
		var request api.FenceRequest
		if !decodeBody(w, r, &request) {
			return
		}
		outcome, err := h.control.Reports.Fence(r.Context(), request.DispatchID, request.SessionID)
		switch {
		case errors.Is(err, executor.ErrInvalidDispatch):
			writeError(w, 422, "INVALID_DISPATCH", "invalid dispatch identity")
		case errors.Is(err, executor.ErrDispatchConflict):
			writeError(w, 409, "DISPATCH_CONFLICT", "dispatch identity conflict")
		case err != nil:
			storeError(w)
		default:
			writeJSON(w, 200, api.FenceResult{FenceRequest: request, Disposition: outcome})
		}
		return
	}
	if r.URL.Path == api.ConfirmPath {
		if !allow(w, r, http.MethodPost) {
			return
		}
		var c api.Confirmation
		if !decodeBody(w, r, &c) {
			return
		}
		update := h.control.Reports.ConfirmReport
		if c.Quarantine {
			update = h.control.Reports.QuarantineReport
		}
		err := update(r.Context(), c.DispatchID, c.Sequence)
		if errors.Is(err, executor.ErrStaleRun) {
			writeError(w, 409, "REPORT_MISMATCH", "unknown report or sequence")
			return
		}
		if err != nil {
			storeError(w)
			return
		}
		writeJSON(w, 200, c)
		return
	}
	if !allow(w, r, http.MethodGet) {
		return
	}
	if r.URL.Path == api.HeartbeatPath {
		writeJSON(w, 200, h.control.Heartbeat(r.Context(), h.workers.Active()))
		return
	}
	batch, err := h.control.Reports.PendingReports(r.Context())
	if err != nil {
		storeError(w)
		return
	}
	writeJSON(w, 200, batch)
}

func (h *Handler) page(w http.ResponseWriter, r *http.Request, run executor.Run) {
	q := r.URL.Query()
	var after int64
	var err error
	if q.Has("cursor") {
		after, err = strconv.ParseInt(q.Get("cursor"), 10, 64)
		if err != nil || after <= 0 || len(q["cursor"]) != 1 || strconv.FormatInt(after, 10) != q.Get("cursor") {
			writeError(w, 400, "INVALID_ARGUMENT", "invalid result cursor")
			return
		}
	}
	limit, err := strconv.Atoi(q.Get("limit"))
	if err != nil || limit < 1 || limit > 1000 || len(q["limit"]) != 1 || h.control == nil {
		writeError(w, 400, "INVALID_ARGUMENT", "invalid result page size")
		return
	}
	page, err := h.control.ResultPage(r.Context(), run, after, limit)
	switch {
	case errors.Is(err, executor.ErrInvalidResult):
		writeError(w, 422, "INVALID_RESULT", "invalid result page")
	case err != nil:
		storeError(w)
	default:
		writeJSON(w, 200, page)
	}
}

// Recover 必须在持有节点锁时调用，恢复与新受理共用同一个执行位上限。
func (h *Handler) Recover(ctx context.Context, store *executor.PostgresStore) error {
	return h.workers.Recover(ctx, h.runtime, store)
}
