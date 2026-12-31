// Package schedulerhttp 将固定授权的站点接到 Scheduler。
package schedulerhttp

import (
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	api "github.com/goplus/rescratch/api/scheduler"
)

// NewHandler 只接受启动时绑定的站点，提交方和订阅范围由 Site 核对。
func NewHandler(site api.ConfiguredSite, token string) (http.Handler, error) {
	if site == nil || !api.ValidSiteToken(token) {
		return nil, errors.New("scheduler site and valid site token required")
	}
	mux := http.NewServeMux()
	batch, hasBatch := site.(api.BatchSite)
	mux.HandleFunc("POST "+api.TasksPath, func(w http.ResponseWriter, r *http.Request) {
		var spec api.TaskSpec
		if !decode(w, r, &spec) {
			return
		}
		ref, err := site.SubmitTask(r.Context(), spec)
		var full *api.QueueFullError
		var reject *api.PermanentRejectError
		switch {
		case errors.As(err, &full):
			write(w, http.StatusTooManyRequests, full)
		case errors.As(err, &reject):
			write(w, http.StatusUnprocessableEntity, map[string]string{"code": reject.Code})
		default:
			reply(w, ref, err)
		}
	})
	mux.HandleFunc("GET "+api.TasksPath+"/{id}", func(w http.ResponseWriter, r *http.Request) {
		v, err := site.GetTask(r.Context(), r.PathValue("id"))
		reply(w, v, err)
	})
	mux.HandleFunc("POST "+api.EventsPath, func(w http.ResponseWriter, r *http.Request) {
		var q api.EventCursor
		if !decode(w, r, &q) {
			return
		}
		page, err := site.WatchEvents(r.Context(), q)
		if q.Cursor != "" && errors.Is(err, sql.ErrNoRows) {
			w.WriteHeader(http.StatusGone)
			return
		}
		reply(w, page, err)
	})
	mux.HandleFunc("GET "+api.DefaultsPath+"/{kind}", func(w http.ResponseWriter, r *http.Request) {
		v, err := site.GetUsageDefaults(r.Context(), r.PathValue("kind"))
		reply(w, v, err)
	})
	mux.HandleFunc("POST "+api.BatchSubmitPath, func(w http.ResponseWriter, r *http.Request) {
		if !hasBatch {
			write(w, http.StatusNotImplemented, map[string]string{"code": "BATCH_API_UNAVAILABLE"})
			return
		}
		var request api.BatchSubmitRequest
		if !decode(w, r, &request) {
			return
		}
		if err := request.Validate(); err != nil {
			write(w, http.StatusBadRequest, map[string]string{"code": "INVALID_BATCH", "message": err.Error()})
			return
		}
		v, err := batch.BatchSubmit(r.Context(), request)
		if err != nil {
			reply(w, v, err)
			return
		}
		write(w, http.StatusOK, v)
	})
	mux.HandleFunc("POST "+api.ResultsPullPath, func(w http.ResponseWriter, r *http.Request) {
		if !hasBatch {
			write(w, http.StatusNotImplemented, map[string]string{"code": "BATCH_API_UNAVAILABLE"})
			return
		}
		var request api.ResultsPullRequest
		if !decode(w, r, &request) {
			return
		}
		if err := request.Validate(); err != nil {
			write(w, http.StatusBadRequest, map[string]string{"code": "INVALID_RESULTS_PULL", "message": err.Error()})
			return
		}
		v, err := batch.PullResults(r.Context(), request)
		reply(w, v, err)
	})
	mux.HandleFunc("POST "+api.ResultsAckPath, func(w http.ResponseWriter, r *http.Request) {
		if !hasBatch {
			write(w, http.StatusNotImplemented, map[string]string{"code": "BATCH_API_UNAVAILABLE"})
			return
		}
		var request api.ResultsAckRequest
		if !decode(w, r, &request) {
			return
		}
		if err := request.Validate(); err != nil {
			write(w, http.StatusBadRequest, map[string]string{"code": "INVALID_RESULTS_ACK", "message": err.Error()})
			return
		}
		v, err := batch.AckResults(r.Context(), request)
		reply(w, v, err)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	}), nil
}

// NewHandlerWithPull 合并 Discovery 站点接口和 Executor Pull 接口。两类接口各自使用令牌，
// Executor 不会因为拿到执行令牌而获得 Discovery 提交权限。
func NewHandlerWithPull(site api.ConfiguredSite, siteToken string, pull ExecutorPullConfig) (http.Handler, error) {
	siteHandler, err := NewHandler(site, siteToken)
	if err != nil {
		return nil, err
	}
	pullHandler, err := NewExecutorPullHandler(pull)
	if err != nil {
		return nil, err
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == api.ExecutorPullPath {
			pullHandler.ServeHTTP(w, r)
			return
		}
		siteHandler.ServeHTTP(w, r)
	}), nil
}

// NewHandlerWithExecutor 合并站点、Pull 和 Push 接口。
func NewHandlerWithExecutor(site api.ConfiguredSite, siteToken string, pull ExecutorPullConfig, push PushService) (http.Handler, error) {
	handler, err := NewHandlerWithPull(site, siteToken, pull)
	if err != nil {
		return nil, err
	}
	pushHandler, err := NewExecutorPushHandler(pull.Tokens, push)
	if err != nil {
		return nil, err
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == api.ExecutorPushPath {
			pushHandler.ServeHTTP(w, r)
			return
		}
		handler.ServeHTTP(w, r)
	}), nil
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<20))
	dec.DisallowUnknownFields()
	if dec.Decode(v) != nil || dec.Decode(new(json.RawMessage)) != io.EOF {
		w.WriteHeader(http.StatusBadRequest)
		return false
	}
	return true
}
func reply(w http.ResponseWriter, v any, err error) {
	if errors.Is(err, sql.ErrNoRows) {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	write(w, http.StatusOK, v)
}
func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
