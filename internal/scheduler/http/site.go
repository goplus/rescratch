// Package schedulerhttp 将固定授权的站点接到 Scheduler。
package schedulerhttp

import (
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// NewHandler 只接受启动时绑定的站点，提交方和订阅范围由 Site 核对。
func NewHandler(site api.ConfiguredSite, token string) (http.Handler, error) {
	return NewNotifyingHandler(site, token, nil)
}

func NewNotifyingHandler(site api.ConfiguredSite, token string, wake chan<- struct{}) (http.Handler, error) {
	if site == nil || !api.ValidSiteToken(token) {
		return nil, errors.New("scheduler site and valid site token required")
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.TasksPath, func(w http.ResponseWriter, r *http.Request) {
		var spec api.TaskSpec
		if !decode(w, r, &spec) {
			return
		}
		ref, err := site.SubmitTask(r.Context(), spec)
		if err == nil && !ref.Reused {
			select {
			case wake <- struct{}{}:
			default:
			}
		}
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
	if groups, ok := site.(api.GroupReader); ok {
		mux.HandleFunc("GET "+api.GroupPath+"/{group}", func(w http.ResponseWriter, r *http.Request) {
			ms, err := strconv.Atoi(r.URL.Query().Get("window_ms"))
			if err != nil || ms < 1 || ms > 60000 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			v, err := groups.GetGroupStatus(r.Context(), r.PathValue("group"), time.Duration(ms)*time.Millisecond)
			reply(w, v, err)
		})
	}
	mux.HandleFunc("GET "+api.DefaultsPath+"/{kind}", func(w http.ResponseWriter, r *http.Request) {
		v, err := site.GetUsageDefaults(r.Context(), r.PathValue("kind"))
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
