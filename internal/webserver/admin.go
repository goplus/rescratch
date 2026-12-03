package webserver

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
	api "github.com/goplus/rescratch/api/web"
)

var ErrUnauthenticated = errors.New("unauthenticated")
var ErrCollectionRunNotFound = errors.New("collection run not found")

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

type RunFilter struct {
	BeforeAt *time.Time
	BeforeID string
	Limit    int
}
type RunResultFilter struct {
	Status  string
	AfterID int64
	Limit   int
}

// AdminReader 只读取真实轮次结果与请求审计；不触发重新采集。
type AdminReader interface {
	ListCollectionRuns(context.Context, RunFilter) ([]api.CollectionRunSummaryResponse, error)
	GetCollectionRun(context.Context, string) (api.CollectionRunSummaryResponse, error)
	ListCollectionRunResults(context.Context, string, RunResultFilter) ([]api.CollectionRunItemResponse, error)
	GetRunRequestStats(context.Context, string) (api.GetRunRequestStatsResponse, error)
	CheckAdmin(context.Context) error
}

func (s *server) adminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/admin/collection-runs", s.runList)
	mux.HandleFunc("/api/v1/admin/collection-runs/{runId}", s.runDetail)
	mux.HandleFunc("/api/v1/admin/collection-runs/{runId}/results", s.runResults)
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
func (s *server) unauthenticated(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	writeError(w, r, 401, "UNAUTHENTICATED", "valid bearer token required")
}

type runCursor struct {
	Version  int        `json:"v"`
	Resource string     `json:"resource"`
	RunID    string     `json:"runId,omitempty"`
	Status   string     `json:"status,omitempty"`
	At       *time.Time `json:"at,omitempty"`
	BeforeID string     `json:"beforeId,omitempty"`
	AfterID  int64      `json:"afterId,omitempty"`
}

func parsePageLimit(raw string, present bool) (int, error) {
	if !present {
		return 50, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || !digits(raw) || n < 1 || n > 200 {
		return 0, errors.New("invalid page limit")
	}
	return n, nil
}
func decodeRunCursor(raw string) (runCursor, error) {
	var c runCursor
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
func encodeRunCursor(c runCursor) string {
	data, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(data)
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

func (s *server) runList(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	q, err := queryValues(r, "limit", "marker")
	if err != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid query parameters")
		return
	}
	_, present := q["limit"]
	limit, err := parsePageLimit(q.Get("limit"), present)
	if err != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "limit must be between 1 and 200")
		return
	}
	filter := RunFilter{Limit: limit + 1}
	if raw := q.Get("marker"); raw != "" {
		c, err := decodeRunCursor(raw)
		if err != nil || c.Resource != "runs" || c.RunID != "" || c.Status != "" || c.At == nil || c.At.IsZero() || c.At.Year() < 1 || c.AfterID != 0 || !validRunID(c.BeforeID) {
			writeError(w, r, 400, "INVALID_MARKER", "invalid run marker")
			return
		}
		filter.BeforeAt, filter.BeforeID = c.At, c.BeforeID
	}
	if s.admin == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	items, err := s.admin.ListCollectionRuns(r.Context(), filter)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	response := api.ListCollectionRunsResponse{Items: items, Limit: limit}
	if len(items) > limit {
		last := items[limit-1]
		response.Items = items[:limit]
		response.NextMarker = encodeRunCursor(runCursor{Version: 1, Resource: "runs", At: &last.StartedAt, BeforeID: last.RunID})
	}
	if response.Items == nil {
		response.Items = []api.CollectionRunSummaryResponse{}
	}
	writeJSON(w, 200, response)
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
func (s *server) runDetail(w http.ResponseWriter, r *http.Request) {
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
	writeJSON(w, 200, result)
}
func (s *server) runResults(w http.ResponseWriter, r *http.Request) {
	id, q, ok := s.runRequest(w, r, "limit", "marker", "status")
	if !ok {
		return
	}
	_, present := q["limit"]
	limit, err := parsePageLimit(q.Get("limit"), present)
	status := q.Get("status")
	if err != nil || !validResultStatus(status) {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid result filter or limit")
		return
	}
	filter := RunResultFilter{Limit: limit + 1, Status: status}
	if raw := q.Get("marker"); raw != "" {
		c, err := decodeRunCursor(raw)
		if err != nil || c.Resource != "results" || c.RunID != id || c.Status != status || c.AfterID <= 0 || c.At != nil || c.BeforeID != "" {
			writeError(w, r, 400, "INVALID_MARKER", "invalid result marker")
			return
		}
		filter.AfterID = c.AfterID
	}
	if s.admin == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	items, err := s.admin.ListCollectionRunResults(r.Context(), id, filter)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	response := api.ListCollectionRunResultsResponse{Items: items, Limit: limit}
	if len(items) > limit {
		response.Items = items[:limit]
		response.NextMarker = encodeRunCursor(runCursor{Version: 1, Resource: "results", RunID: id, Status: status, AfterID: items[limit-1].ProjectID})
	}
	if response.Items == nil {
		response.Items = []api.CollectionRunItemResponse{}
	}
	writeJSON(w, 200, response)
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
	result, err := s.statsCache.load(r.Context(), id, 128, 5*time.Second, func(ctx context.Context) (api.GetRunRequestStatsResponse, error) {
		return s.admin.GetRunRequestStats(ctx, id)
	})
	if err != nil {
		s.readError(w, r, err)
		return
	}
	writeJSON(w, 200, result)
}
