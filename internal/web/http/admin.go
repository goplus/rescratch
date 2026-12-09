package web

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	syncapi "github.com/goplus/rescratch/api/sync"
	api "github.com/goplus/rescratch/api/web"
)

var ErrUnauthenticated = errors.New("unauthenticated")
var ErrCollectionRunNotFound = errors.New("collection run not found")
var errInvalidReportQuery = errors.New("invalid report query")
var errInvalidReportMarker = errors.New("invalid report marker")

const adminTokenMinBytes = 16
const adminTokenMaxBytes = 4096

// AdminAuthorizer 验证身份并返回管理查询权限；无效身份返回 ErrUnauthenticated。
type AdminAuthorizer interface {
	Authorize(context.Context, string) (bool, error)
}
type tokenAuthorizer struct{ digest [32]byte }

// NewTokenAuthorizer 仅在内存保存摘要，原始 token 不进入日志或响应。
func NewTokenAuthorizer(token string) (AdminAuthorizer, error) {
	if len(token) < adminTokenMinBytes || len(token) > adminTokenMaxBytes || strings.ContainsAny(token, " \t\r\n") {
		return nil, errors.New("invalid administrator token configuration")
	}
	return &tokenAuthorizer{digest: sha256.Sum256([]byte(token))}, nil
}
func (a *tokenAuthorizer) Authorize(ctx context.Context, token string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	digest := sha256.Sum256([]byte(token))
	if subtle.ConstantTimeCompare(digest[:], a.digest[:]) != 1 {
		return false, ErrUnauthenticated
	}
	return true, nil
}

func WithAdminAuthorizer(a AdminAuthorizer) HandlerOption {
	return func(s *server) { s.authorizer = a }
}

// AdminReader reads the Sync service through its private reports API.
type AdminReader interface {
	ListScheduleSubmissions(context.Context, url.Values) (syncapi.SubmissionsPage, error)
	ListCollectionResults(context.Context, url.Values) (api.ListCollectionResultsResponse, error)
	ListCollectionRuns(context.Context, url.Values) (api.ListCollectionRunsResponse, error)
	GetCollectionRun(context.Context, string) (api.CollectionRunSummaryResponse, error)
	ListCollectionRunResults(context.Context, string, url.Values) (api.ListCollectionRunResultsResponse, error)
	GetRunRequestStats(context.Context, string) (api.GetRunRequestStatsResponse, error)
}

func (s *server) adminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/admin/archive-events", s.archiveEvents(false))
	mux.HandleFunc("/api/v1/admin/schedule/submissions", s.scheduleSubmissions(false))
	mux.HandleFunc("/api/v1/admin/collection-results", s.collectionResults(false))
	mux.HandleFunc("/api/v1/admin/collection-runs", s.runList(false))
	mux.HandleFunc("/api/v1/admin/collection-runs/{runId}", s.runDetail(false))
	mux.HandleFunc("/api/v1/admin/collection-runs/{runId}/results", s.runResults(false))
	mux.HandleFunc("/api/v1/admin/collection-runs/{runId}/request-stats", s.runStats)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, 404, "ROUTE_NOT_FOUND", "route not found")
	})
	return s.query(func(w http.ResponseWriter, r *http.Request) {
		values := r.Header.Values("Authorization")
		if s.authorizer == nil || len(values) != 1 || len(values[0]) > len("Bearer ")+adminTokenMaxBytes {
			s.unauthenticated(w, r)
			return
		}
		parts := strings.Split(values[0], " ")
		if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || parts[1] == "" || strings.ContainsAny(parts[1], "\t\r\n") {
			s.unauthenticated(w, r)
			return
		}
		allowed, err := s.authorizer.Authorize(r.Context(), parts[1])
		if errors.Is(err, ErrUnauthenticated) {
			s.unauthenticated(w, r)
			return
		}
		if err != nil {
			s.readError(w, r, err)
			return
		}
		if !allowed {
			writeError(w, r, 403, "PERMISSION_DENIED", "administrator permission required")
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (s *server) scheduleSubmissions(public bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !getOnly(w, r) {
			return
		}
		q, err := queryValues(r, "status", "from", "to", "limit", "marker")
		if err != nil || normalizePageLimit(q) != nil {
			s.readError(w, r, errInvalidReportQuery)
			return
		}
		if s.admin == nil {
			s.readError(w, r, ErrStorageUnavailable)
			return
		}
		page, err := s.admin.ListScheduleSubmissions(r.Context(), q)
		if err != nil {
			s.readError(w, r, err)
			return
		}
		if !public {
			writeJSON(w, http.StatusOK, page)
			return
		}
		items := make([]api.ScheduleSubmissionResponse, 0, len(page.Items))
		for _, item := range page.Items {
			code := item.ErrorCode
			if code != nil {
				switch *code {
				case "INVALID_PROJECT_LIST", "RUN_ACTIVE", "SCHEDULE_INTERRUPTED", "SYNC_OUTCOME_UNCONFIRMED":
				default:
					reason := "SUBMISSION_ERROR"
					code = &reason
				}
			}
			items = append(items, api.ScheduleSubmissionResponse{
				Status: item.Status, RunID: item.RunID, AttemptCount: item.AttemptCount,
				StartedAt: item.StartedAt, UpdatedAt: item.UpdatedAt, ErrorCode: code,
			})
		}
		writeJSON(w, http.StatusOK, api.ListScheduleSubmissionsResponse{
			Items: items, Limit: page.Limit, NextMarker: page.NextMarker, From: page.From, To: page.To,
		})
	}
}
func (s *server) unauthenticated(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	writeError(w, r, 401, "UNAUTHENTICATED", "valid bearer token required")
}

func normalizePageLimit(q url.Values) error {
	if !q.Has("limit") {
		return nil
	}
	raw := q.Get("limit")
	n, err := strconv.Atoi(raw)
	if err != nil || !digits(raw) || n < 1 || n > 200 {
		return errInvalidReportQuery
	}
	// Public pagination accepts leading zeroes. Sync expects canonical decimal.
	q.Set("limit", strconv.Itoa(n))
	return nil
}
func decodeRunCursor(raw string) (syncapi.ReportCursor, error) {
	var c syncapi.ReportCursor
	if len(raw) > 4096 {
		return c, errors.New("marker too long")
	}
	data, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return c, err
	}
	err = json.Unmarshal(data, &c)
	if err != nil || c.Version != 1 {
		return c, errors.New("invalid marker")
	}
	return c, nil
}
func validRunID(raw string) bool {
	id, err := uuid.Parse(raw)
	return err == nil && id != uuid.Nil && id.String() == raw
}
func validResultStatus(status string) bool {
	switch status {
	case "", "pending", "collecting", "complete", "partial", "inaccessible", "failed":
		return true
	}
	return false
}

func (s *server) collectionResults(public bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !getOnly(w, r) {
			return
		}
		params := []string{"status", "limit", "marker"}
		if !public {
			params = append(params, "from", "to")
		}
		q, err := queryValues(r, params...)
		if err != nil || normalizePageLimit(q) != nil {
			s.readError(w, r, errInvalidReportQuery)
			return
		}
		if public {
			if q.Has("status") && q.Get("status") != "failed" {
				s.readError(w, r, errInvalidReportQuery)
				return
			}
			q.Set("status", "failed")
		}
		if s.admin == nil {
			s.readError(w, r, ErrStorageUnavailable)
			return
		}
		result, err := s.admin.ListCollectionResults(r.Context(), q)
		if err != nil {
			s.readError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
	}
}

func (s *server) runList(public bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !getOnly(w, r) {
			return
		}
		q, err := queryValues(r, "limit", "marker")
		if err != nil {
			writeError(w, r, 400, "INVALID_ARGUMENT", "invalid query parameters")
			return
		}
		if err := normalizePageLimit(q); err != nil {
			writeError(w, r, 400, "INVALID_ARGUMENT", "limit must be between 1 and 200")
			return
		}

		if raw := q.Get("marker"); raw != "" {
			c, err := decodeRunCursor(raw)
			if err != nil || c.Resource != "runs" || c.RunID != "" || c.Status != "" || c.At == nil || c.At.IsZero() || c.At.Year() < 1 || c.AfterID != 0 || !validRunID(c.BeforeID) {
				writeError(w, r, 400, "INVALID_MARKER", "invalid run marker")
				return
			}

		}
		if s.admin == nil {
			s.readError(w, r, ErrStorageUnavailable)
			return
		}
		response, err := s.admin.ListCollectionRuns(r.Context(), q)
		if err != nil {
			s.readError(w, r, err)
			return
		}
		if public {
			items := make([]api.CollectionRunStatus, 0, len(response.Items))
			for _, run := range response.Items {
				items = append(items, api.PublicRunStatus(run))
			}
			writeJSON(w, 200, syncapi.ReportPage[api.CollectionRunStatus]{Items: items, Limit: response.Limit, NextMarker: response.NextMarker})
			return
		}
		writeJSON(w, 200, response)
	}
}

func (s *server) runRequest(w http.ResponseWriter, r *http.Request, allowed ...string) (string, url.Values, bool) {
	if !getOnly(w, r) {
		return "", nil, false
	}
	id := r.PathValue("runId")
	if !validRunID(id) {
		writeError(w, r, 400, "INVALID_ARGUMENT", "runId must be a canonical nonzero UUID")
		return "", nil, false
	}
	values, err := queryValues(r, allowed...)
	if err != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid query parameters")
		return "", nil, false
	}
	return id, values, true
}
func (s *server) runDetail(public bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, _, ok := s.runRequest(w, r)
		if !ok {
			return
		}
		if s.admin == nil {
			s.readError(w, r, ErrStorageUnavailable)
			return
		}
		result, err := s.admin.GetCollectionRun(r.Context(), id)
		if err != nil {
			s.readError(w, r, err)
			return
		}
		if public {
			writeJSON(w, 200, api.PublicRunStatus(result))
			return
		}
		writeJSON(w, 200, result)
	}
}
func (s *server) runResults(public bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, q, ok := s.runRequest(w, r, "limit", "marker", "status")
		if !ok {
			return
		}
		status := q.Get("status")
		if public && !q.Has("status") {
			status = "failed"
			q.Set("status", status)
		}
		if err := normalizePageLimit(q); err != nil || !validResultStatus(status) || (public && status != "failed") {
			writeError(w, r, 400, "INVALID_ARGUMENT", "invalid result filter or limit")
			return
		}

		if raw := q.Get("marker"); raw != "" {
			c, err := decodeRunCursor(raw)
			if err != nil || c.Resource != "results" || c.RunID != id || c.Status != status || c.AfterID <= 0 || c.At != nil || c.BeforeID != "" {
				writeError(w, r, 400, "INVALID_MARKER", "invalid result marker")
				return
			}

		}
		if s.admin == nil {
			s.readError(w, r, ErrStorageUnavailable)
			return
		}
		response, err := s.admin.ListCollectionRunResults(r.Context(), id, q)
		if err != nil {
			s.readError(w, r, err)
			return
		}
		if public {
			items := make([]api.CollectionFailure, 0, len(response.Items))
			for _, item := range response.Items {
				items = append(items, api.CollectionFailure{
					ProjectID: item.ProjectID, Status: item.Status, Phase: item.Phase,
					AttemptCount: item.AttemptCount, FinishedAt: item.FinishedAt, ErrorCode: item.ErrorCode,
				})
			}
			writeJSON(w, 200, syncapi.ReportPage[api.CollectionFailure]{Items: items, Limit: response.Limit, NextMarker: response.NextMarker})
			return
		}
		writeJSON(w, 200, response)
	}
}

// WithStatsCacheTTL 调整请求统计的缓存时长；非正值表示不缓存。
func WithStatsCacheTTL(ttl time.Duration) HandlerOption {
	return func(s *server) { s.statsTTL = ttl }
}

func (s *server) runStats(w http.ResponseWriter, r *http.Request) {
	id, _, ok := s.runRequest(w, r)
	if !ok {
		return
	}
	if s.admin == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	fetch := func(ctx context.Context) (api.GetRunRequestStatsResponse, error) {
		return s.admin.GetRunRequestStats(ctx, id)
	}
	if s.statsTTL <= 0 {
		result, err := fetch(r.Context())
		if err != nil {
			s.readError(w, r, err)
			return
		}
		writeJSON(w, 200, result)
		return
	}
	result, err := s.statsCache.load(r.Context(), id, 128, s.statsTTL, fetch)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	writeJSON(w, 200, result)
}
