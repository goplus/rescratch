package historyhttp

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/google/uuid"

	executorapi "github.com/goplus/rescratch/api/executor"
	"github.com/goplus/rescratch/internal/executor/history"
)

func NewHandler(s Service, scheduleToken string, readerTokens ...string) (http.Handler, error) {
	if s.DB == nil || !executorapi.ValidHistoryToken(scheduleToken) || len(readerTokens) > 1 {
		return nil, errors.New("invalid Executor history settings")
	}
	readerToken := ""
	if len(readerTokens) == 1 {
		readerToken = readerTokens[0]
		if readerToken != "" && (!executorapi.ValidHistoryToken(readerToken) || readerToken == scheduleToken) {
			return nil, errors.New("invalid Executor history settings")
		}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Request-ID", uuid.NewString())
		authorization := r.Header.Get("Authorization")
		if authorization != "Bearer "+scheduleToken && (readerToken == "" || authorization != "Bearer "+readerToken) {
			writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED", "valid service token required")
			return
		}
		if r.Method != http.MethodGet {
			if readerToken != "" && authorization == "Bearer "+readerToken {
				writeError(w, http.StatusForbidden, "PERMISSION_DENIED", "executor reader permission required")
				return
			}
			w.Header().Set("Allow", http.MethodGet)
			writeError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
			return
		}
		path, q := r.URL.Path, r.URL.Query()
		var out any
		var err error
		switch {
		case path == executorapi.HistoryCollectionResultsPath:
			out, err = s.ListCollectionResults(r.Context(), q)
		case path == executorapi.HistoryRunsPath:
			out, err = s.ListRuns(r.Context(), q)
		case strings.HasPrefix(path, executorapi.HistoryRunsPath+"/"):
			parts := strings.Split(strings.TrimPrefix(path, executorapi.HistoryRunsPath+"/"), "/")
			if len(parts) == 1 {
				out, err = s.GetRun(r.Context(), parts[0])
			} else if len(parts) == 2 {
				switch parts[1] {
				case "results":
					out, err = s.ListRunResults(r.Context(), parts[0], q)
				case "request-stats":
					out, err = s.GetRequestStats(r.Context(), parts[0])
				case "stage-stats":
					out, err = s.GetStageStats(r.Context(), parts[0])
				default:
					http.NotFound(w, r)
					return
				}
			} else {
				http.NotFound(w, r)
				return
			}
		default:
			http.NotFound(w, r)
			return
		}
		if err != nil {
			switch {
			case errors.Is(err, sql.ErrNoRows):
				writeError(w, http.StatusNotFound, "COLLECTION_RUN_NOT_FOUND", "collection run not found")
			case errors.Is(err, history.ErrInvalidMarker):
				writeError(w, http.StatusBadRequest, "INVALID_MARKER", "invalid marker")
			case errors.Is(err, history.ErrInvalidQuery):
				writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid history query")
			default:
				writeError(w, http.StatusServiceUnavailable, "EXECUTOR_STORE_UNAVAILABLE", "executor store unavailable")
			}
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(out)
	}), nil
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(executorapi.ErrorResponse{Code: code, Message: message, RequestID: w.Header().Get("X-Request-ID")})
}
