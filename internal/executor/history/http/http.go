package historyhttp

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	executorapi "github.com/goplus/rescratch/api/executor"
)

func NewHandler(s Service, token string, _ ...string) (http.Handler, error) {
	if s.DB == nil || !executorapi.ValidHistoryToken(token) {
		return nil, errors.New("invalid Executor history settings")
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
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
			if errors.Is(err, sql.ErrNoRows) {
				w.WriteHeader(http.StatusNotFound)
			} else {
				w.WriteHeader(http.StatusBadRequest)
			}
			return
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(out)
	}), nil
}
