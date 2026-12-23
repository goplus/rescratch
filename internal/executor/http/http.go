// Package executorhttp exposes the private Executor dispatch and result APIs.
package executorhttp

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/google/uuid"
	executorapi "github.com/goplus/rescratch/api/executor"
	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
)

type Service struct {
	Runtime *executor.Runtime
	Token   string
}

func NewHandler(service Service) (http.Handler, error) {
	if service.Runtime == nil || !validToken(service.Token) {
		return nil, errors.New("invalid Executor HTTP settings")
	}
	tokenHash := sha256.Sum256([]byte(service.Token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Request-ID", uuid.NewString())
		if !authorized(r, tokenHash) {
			writeError(w, http.StatusUnauthorized, "UNAUTHENTICATED")
			return
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == executorapi.DispatchPath:
			var dispatch schedulerapi.Dispatch
			if !decodeJSON(w, r, &dispatch) {
				return
			}
			run, err := service.Runtime.Execute(r.Context(), dispatch)
			if err != nil {
				writeJSON(w, http.StatusUnprocessableEntity, run)
				return
			}
			writeJSON(w, http.StatusOK, run)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, executorapi.DispatchPath+"/"):
			id := strings.TrimPrefix(r.URL.Path, executorapi.DispatchPath+"/")
			run, ok, err := service.Runtime.Store.Get(r.Context(), id)
			if err != nil {
				writeError(w, http.StatusServiceUnavailable, "EXECUTOR_STORE_UNAVAILABLE")
			} else if !ok {
				writeError(w, http.StatusNotFound, "DISPATCH_NOT_FOUND")
			} else {
				writeJSON(w, http.StatusOK, run)
			}
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, executorapi.ResultPath+"/"):
			ref := strings.TrimPrefix(r.URL.Path, executorapi.ResultPath+"/")
			run, ok, err := service.Runtime.Store.FindResult(r.Context(), ref)
			if err != nil {
				writeError(w, http.StatusServiceUnavailable, "EXECUTOR_STORE_UNAVAILABLE")
			} else if !ok {
				writeError(w, http.StatusNotFound, "RESULT_NOT_FOUND")
			} else {
				writeJSON(w, http.StatusOK, run.Result)
			}
		default:
			writeError(w, http.StatusNotFound, "ROUTE_NOT_FOUND")
		}
	}), nil
}

func validToken(token string) bool {
	return len(token) >= 16 && !strings.ContainsAny(token, " \t\r\n")
}

func authorized(r *http.Request, expected [32]byte) bool {
	if len(r.Header.Values("Authorization")) != 1 {
		return false
	}
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || !validToken(token) {
		return false
	}
	digest := sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(digest[:], expected[:]) == 1
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT")
		return false
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT")
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]string{"code": code})
}
