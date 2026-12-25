package executorhttp

import (
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"errors"
	"net/http"
	"strings"

	executorapi "github.com/goplus/rescratch/api/executor"
	"github.com/goplus/rescratch/internal/executor/history"
)

func (h *Handler) readerAuthorized(r *http.Request) bool {
	_, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || token == "" {
		return false
	}
	digest := sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(digest[:], h.reader[:]) == 1
}

func (h *Handler) historyRequest(w http.ResponseWriter, r *http.Request) {
	if h.history == nil {
		writeError(w, http.StatusNotFound, "ROUTE_NOT_FOUND", "route not found")
		return
	}
	if r.Method != http.MethodGet {
		allow(w, r, http.MethodGet)
		return
	}
	path, q := r.URL.Path, r.URL.Query()
	var out any
	var err error
	switch {
	case path == executorapi.HistoryCollectionResultsPath:
		out, err = h.history.ListCollectionResults(r.Context(), q)
	case path == executorapi.HistoryRunsPath:
		out, err = h.history.ListRuns(r.Context(), q)
	case strings.HasPrefix(path, executorapi.HistoryRunsPath+"/"):
		parts := strings.Split(strings.TrimPrefix(path, executorapi.HistoryRunsPath+"/"), "/")
		if len(parts) == 1 {
			out, err = h.history.GetRun(r.Context(), parts[0])
		} else if len(parts) == 2 {
			switch parts[1] {
			case "results":
				out, err = h.history.ListRunResults(r.Context(), parts[0], q)
			case "request-stats":
				out, err = h.history.GetRequestStats(r.Context(), parts[0])
			case "stage-stats":
				out, err = h.history.GetStageStats(r.Context(), parts[0])
			default:
				writeError(w, http.StatusNotFound, "ROUTE_NOT_FOUND", "route not found")
				return
			}
		} else {
			writeError(w, http.StatusNotFound, "ROUTE_NOT_FOUND", "route not found")
			return
		}
	default:
		writeError(w, http.StatusNotFound, "ROUTE_NOT_FOUND", "route not found")
		return
	}
	if err != nil {
		switch {
		case errors.Is(err, history.ErrInvalidQuery):
			writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid history query")
		case errors.Is(err, history.ErrInvalidMarker):
			writeError(w, http.StatusBadRequest, "INVALID_MARKER", "invalid history marker")
		case errors.Is(err, sql.ErrNoRows):
			writeError(w, http.StatusNotFound, "COLLECTION_RUN_NOT_FOUND", "collection run not found")
		default:
			storeError(w)
		}
		return
	}
	writeJSON(w, http.StatusOK, out)
}
