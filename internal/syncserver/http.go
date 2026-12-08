package syncserver

import (
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/sync"
)

func validToken(token string) bool {
	return len(token) >= 16 && len(token) <= 4096 && !strings.ContainsAny(token, " \t\r\n")
}

func NewHandler(s Service, scheduleToken, readToken string) (http.Handler, error) {
	if s.DB == nil || s.MaxProjects < 1 || s.MaxProjects > 1_000_000 || s.Workers < 1 || s.RPS <= 0 ||
		!validToken(scheduleToken) || readToken != "" && (!validToken(readToken) || readToken == scheduleToken) {
		return nil, errors.New("invalid Sync settings or service tokens")
	}
	scheduler := sha256.Sum256([]byte(scheduleToken))
	reader := sha256.Sum256([]byte(readToken))
	hasReader := readToken != ""
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", uuid.NewString())
		w.Header().Set("Cache-Control", "no-store")
		if len(r.Header.Values("Authorization")) != 1 {
			unauthorized(w)
			return
		}
		scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") || !validToken(token) {
			unauthorized(w)
			return
		}
		digest := sha256.Sum256([]byte(token))
		isScheduler := subtle.ConstantTimeCompare(digest[:], scheduler[:]) == 1
		isReader := hasReader && subtle.ConstantTimeCompare(digest[:], reader[:]) == 1
		if !isScheduler && !isReader {
			unauthorized(w)
			return
		}
		if r.URL.Path == api.CollectionResultsPath && r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			failure(w, 405, "METHOD_NOT_ALLOWED", "method not allowed")
			return
		}
		if r.Method == http.MethodPost && !isScheduler {
			failure(w, 403, "PERMISSION_DENIED", "scheduler permission required")
			return
		}
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			respond(w, nil, errInvalid)
			return
		}
		if r.URL.Path == api.CollectionResultsPath {
			out, err := s.collectionResults(r.Context(), q)
			respond(w, out, err)
			return
		}
		if r.URL.Path == api.ScheduleSubmissionsPath {
			switch r.Method {
			case http.MethodGet:
				out, err := s.listSubmissions(r.Context(), q)
				respond(w, out, err)
			case http.MethodPost:
				if len(q) > 0 {
					respond(w, nil, errInvalid)
					return
				}
				var req api.SubmissionUpdate
				if !decodeRequest(w, r, 4096, &req) {
					return
				}
				out, err := s.recordSubmission(r.Context(), "scheduler", req)
				respond(w, out, err)
			default:
				w.Header().Set("Allow", "GET, POST")
				failure(w, 405, "METHOD_NOT_ALLOWED", "method not allowed")
			}
			return
		}
		if r.URL.Path == api.RunsPath && r.Method == http.MethodPost {
			if len(q) > 0 {
				respond(w, nil, errInvalid)
				return
			}
			var req api.SubmitRequest
			if !decodeRequest(w, r, int64(s.MaxProjects)*32+2048, &req) {
				return
			}
			run, created, err := s.submit(r.Context(), "scheduler", req)
			if err != nil {
				respond(w, nil, err)
				return
			}
			status := 200
			if created {
				status = 202
			}
			writeJSON(w, status, run)
			return
		}
		if r.URL.Path != api.RunsPath && !strings.HasPrefix(r.URL.Path, api.RunsPath+"/") {
			failure(w, 404, "ROUTE_NOT_FOUND", "route not found")
			return
		}
		if r.Method != http.MethodGet {
			failure(w, 405, "METHOD_NOT_ALLOWED", "method not allowed")
			return
		}
		rest := strings.TrimPrefix(r.URL.Path, api.RunsPath)
		var id, resource string
		if rest != "" {
			path := strings.Split(rest[1:], "/")
			if len(path) > 2 || len(path) == 2 && path[1] != "results" && path[1] != "request-stats" && path[1] != "stage-stats" {
				failure(w, 404, "ROUTE_NOT_FOUND", "route not found")
				return
			}
			id = path[0]
			if !canonicalID(id) {
				respond(w, nil, errInvalid)
				return
			}
			resource = "detail"
			if len(path) == 2 {
				resource = path[1]
			}
		}
		for key, v := range q {
			page := (resource == "" || resource == "results") && (key == "limit" || key == "marker")
			if len(v) != 1 || (!page && !(resource == "results" && key == "status")) {
				respond(w, nil, errInvalid)
				return
			}
		}
		var out any
		switch resource {
		case "":
			out, err = s.list(r.Context(), q)
		case "detail":
			out, err = s.detail(r.Context(), id)
		case "results":
			out, err = s.results(r.Context(), q, id)
		case "stage-stats":
			out, err = s.stageStats(r.Context(), id)
		case "request-stats":
			out, err = s.stats(r.Context(), id)
		}
		respond(w, out, err)
	}), nil
}

func decodeRequest(w http.ResponseWriter, r *http.Request, limit int64, dst any) bool {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" {
		failure(w, 415, "UNSUPPORTED_MEDIA_TYPE", "application/json required")
		return false
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	dec.DisallowUnknownFields()
	if dec.Decode(dst) != nil || dec.Decode(new(any)) != io.EOF {
		respond(w, nil, errInvalid)
		return false
	}
	return true
}

func respond(w http.ResponseWriter, body any, err error) {
	switch {
	case err == nil:
		writeJSON(w, 200, body)
	case errors.Is(err, errInvalid):
		failure(w, 400, "INVALID_ARGUMENT", "invalid task or query")
	case errors.Is(err, errMarker):
		failure(w, 400, "INVALID_MARKER", "invalid marker")
	case errors.Is(err, errActive):
		failure(w, 409, "RUN_ACTIVE", errActive.Error())
	case errors.Is(err, errMismatch):
		failure(w, 409, "REQUEST_MISMATCH", errMismatch.Error())
	case errors.Is(err, errSubmissionAttempt):
		failure(w, 409, "SUBMISSION_ATTEMPT_MISMATCH", errSubmissionAttempt.Error())
	case errors.Is(err, sql.ErrNoRows):
		failure(w, 404, "COLLECTION_RUN_NOT_FOUND", "collection run not found")
	default:
		slog.Error("Sync database request failed", "requestId", w.Header().Get("X-Request-ID"), "error", err)
		failure(w, 503, "SYNC_UNAVAILABLE", "Sync database unavailable")
	}
}
func unauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	failure(w, 401, "UNAUTHENTICATED", "valid service token required")
}
func failure(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, api.ErrorResponse{Code: code, Message: message, RequestID: w.Header().Get("X-Request-ID")})
}
func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
