// Package web 实现 rescratch-web 的只读 Web API 模块。
package web

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/web/query"
)

type ProjectFilter = query.ProjectFilter

var ErrProjectNotFound = query.ErrProjectNotFound

// ProjectReader 只读 Scratch 业务数据，不暴露文件写入或 Git refs 操作。
// ListProjects 按请求顺序返回不超过 Limit 项。
type ProjectReader interface {
	ListProjects(context.Context, ProjectFilter) ([]api.ProjectListItemResponse, error)
	GetProject(context.Context, int64) (api.ProjectResponse, error)
	Check(context.Context) error
}

type FileMarker interface {
	FileStatus(context.Context, string, string) (string, error)
}
type Ports struct {
	ProjectReader
	Objects       BlobReader
	Files         HistoryReader
	Marker        FileMarker
	Exports       ExportReader
	ArchiveEvents ArchiveEventsReader
	Discussion    DiscussionReader
}

func absent(p any) bool {
	return p == nil || (reflect.ValueOf(p).Kind() == reflect.Pointer && reflect.ValueOf(p).IsNil())
}
func (p Ports) validate(fixture bool) error {
	if absent(p.ProjectReader) {
		return errors.New("project reader is required")
	}
	if !fixture {
		for _, port := range []struct {
			name  string
			value any
		}{{"objects", p.Objects}, {"files", p.Files}, {"marker", p.Marker}, {"exports", p.Exports}} {
			if absent(port.value) {
				return fmt.Errorf("web %s port is required", port.name)
			}
		}
	}
	return nil
}
func NewHandler(ports Ports, fixture bool, options ...HandlerOption) (http.Handler, error) {
	if err := ports.validate(fixture); err != nil {
		return nil, err
	}
	return newHandler(ports, fixture, false, options...)
}
func NewContentHandler(ports Ports, fixture bool) (http.Handler, error) {
	if err := ports.validate(fixture); err != nil {
		return nil, err
	}
	return newHandler(ports, fixture, true)
}
func newHandler(ports Ports, fixture, preview bool, options ...HandlerOption) (http.Handler, error) {
	s := &server{
		reader: ports.ProjectReader, history: ports.Files, marker: ports.Marker, exports: ports.Exports, archive: ports.Objects,
		preview:           preview,
		queryTimeout:      10 * time.Second,
		streamIdleTimeout: 30 * time.Second,
		statsTTL:          5 * time.Second,
	}
	if !absent(ports.ArchiveEvents) {
		s.archiveReports = ports.ArchiveEvents
	}
	if !absent(ports.Discussion) {
		s.discussion = ports.Discussion
	}

	for _, option := range options {
		option(s)
	}
	if s.archive != nil && reflect.ValueOf(s.archive).Kind() == reflect.Pointer && reflect.ValueOf(s.archive).IsNil() {
		return nil, errors.New("blob reader must not be a typed nil")
	}
	if s.authorizer != nil && reflect.ValueOf(s.authorizer).Kind() == reflect.Pointer && reflect.ValueOf(s.authorizer).IsNil() {
		return nil, errors.New("administrator authorizer must not be a typed nil")
	}
	mux := http.NewServeMux()
	if !preview {
		mux.HandleFunc("/api/v1/projects/{projectId}/versions/{versionId}/export", s.exportVersion)
		mux.Handle("/api/v1/admin/", s.adminHandler())
		mux.HandleFunc("/api/v1/archive-events", s.query(s.archiveEvents(true)))
		mux.HandleFunc("/api/v1/collection-results", s.query(s.collectionResults(true)))
		mux.HandleFunc("/api/v1/schedule/submissions", s.query(s.scheduleSubmissions(true)))
		mux.HandleFunc("/api/v1/collection-runs", s.query(s.runList(true)))
		mux.HandleFunc("/api/v1/collection-runs/{runId}", s.query(s.runDetail(true)))
		mux.HandleFunc("/api/v1/collection-runs/{runId}/results", s.query(s.runResults(true)))
		mux.HandleFunc("/api/v1/projects/{projectId}/versions", s.query(s.historyList))
		mux.HandleFunc("/api/v1/projects/{projectId}/resolve", s.query(s.resolve))
		mux.HandleFunc("/api/v1/projects/{projectId}/history/{historyId}", s.query(s.historyDetail))
		mux.HandleFunc("/api/v1/projects/{projectId}/versions/{versionId}", s.query(s.versionDetail))
		mux.HandleFunc("/api/v1/projects/{projectId}/versions/{versionId}/raw", s.rawFile)
		mux.HandleFunc("/api/v1/projects", s.query(s.list))
		mux.HandleFunc("/api/v1/projects/{projectId}", s.query(s.detail))
		mux.HandleFunc("/api/v1/projects/{projectId}/comments", s.query(s.comments))
		mux.HandleFunc("/api/v1/projects/{projectId}/comments/{commentId}/replies", s.query(s.comments))
		mux.HandleFunc("/api/v1/users", s.query(s.authors))
		mux.HandleFunc("/api/v1/users/{userId}", s.query(s.user))
		mux.HandleFunc("/health/live", s.live)
		mux.HandleFunc("/health/ready", s.ready)
	}
	mux.HandleFunc("/api/v1/projects/{projectId}/versions/{versionId}/assets/{md5ext}", s.assetFile)
	mux.HandleFunc("/api/v1/projects/{projectId}/thumbnail", s.thumbnail)
	mux.HandleFunc("/api/v1/users/{userId}/avatar", s.avatar)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, http.StatusNotFound, "ROUTE_NOT_FOUND", "route not found")
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 不复用未验证的用户输入，防止将敏感或超长请求头回显到响应。
		w.Header().Set("X-Request-ID", uuid.NewString())
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		if fixture {
			w.Header().Set("X-Rescratch-Data-Source", "fixture")
		} else {
			w.Header().Set("X-Rescratch-Data-Source", "postgres")
		}
		mux.ServeHTTP(w, r)
	}), nil
}

type server struct {
	marker            FileMarker
	reader            ProjectReader
	history           HistoryReader
	archive           BlobReader
	exports           ExportReader
	admin             AdminReader
	archiveReports    ArchiveEventsReader
	discussion        DiscussionReader
	authorizer        AdminAuthorizer
	preview           bool
	queryTimeout      time.Duration
	streamIdleTimeout time.Duration
	readyCache        queryCache[struct{}]
	statsCache        queryCache[api.GetRunRequestStatsResponse]
	statsTTL          time.Duration
}

// query 只约束业务查询；文件 handler 为定位查询单独创建短上下文。
func (s *server) query(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeoutCause(r.Context(), s.queryTimeout, errServerQueryTimeout)
		defer cancel()
		next(w, r.WithContext(ctx))
	}
}

// HandlerOption 装配只读依赖，不改变业务协议。
type HandlerOption func(*server)

type projectCursor struct {
	Version  int        `json:"v"`
	AfterID  int64      `json:"afterId"`
	Query    string     `json:"q"`
	Status   string     `json:"status"`
	Source   string     `json:"source,omitempty"`
	Sort     string     `json:"sort,omitempty"`
	Observed *time.Time `json:"observed,omitempty"`
	AuthorID int64      `json:"authorId,omitempty"`
}

func (s *server) list(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	params, err := queryValues(r, "q", "status", "source", "sort", "limit", "marker", "authorId")
	if err != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid query parameters")
		return
	}
	filter := ProjectFilter{
		Query:  strings.TrimSpace(params.Get("q")),
		Status: params.Get("status"),
		Source: params.Get("source"),
		Sort:   params.Get("sort"),
		Limit:  50,
	}
	if filter.Sort == "id" {
		filter.Sort = ""
	}
	if params.Has("authorId") {
		id, err := positiveID(params.Get("authorId"))
		if err != nil {
			writeError(w, r, 400, "INVALID_ARGUMENT", "authorId must be a positive int64")
			return
		}
		filter.AuthorID = id
	}
	if (filter.Sort != "" && filter.Sort != "observed") ||
		(filter.Source != "" && filter.Source != "complete" && filter.Source != "partial" && filter.Source != "unarchived") ||
		!utf8.ValidString(filter.Query) || len(filter.Query) > 512 ||
		(filter.Status != "" && filter.Status != "active" && filter.Status != "gone" && filter.Status != "error") {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid project filter or sort")
		return
	}
	if raw, exists := params["limit"]; exists {
		limit, err := strconv.Atoi(raw[0])
		if err != nil || limit < 1 || limit > 200 || !digits(raw[0]) {
			writeError(w, r, 400, "INVALID_ARGUMENT", "limit must be between 1 and 200")
			return
		}
		filter.Limit = limit
	}
	if marker := params.Get("marker"); marker != "" {
		if len(marker) > 4096 {
			writeError(w, r, 400, "INVALID_MARKER", "invalid pagination marker")
			return
		}
		var cursor projectCursor
		data, err := base64.RawURLEncoding.DecodeString(marker)
		if err != nil || json.Unmarshal(data, &cursor) != nil ||
			(cursor.Version != 1 && cursor.Version != 2 && cursor.Version != 3) ||
			(cursor.Version >= 2 && (cursor.Source != filter.Source || cursor.Sort != filter.Sort)) ||
			(cursor.Version < 3 && filter.AuthorID != 0) || cursor.AuthorID != filter.AuthorID ||
			(cursor.Version == 3 && cursor.AuthorID <= 0) ||
			cursor.AfterID <= 0 || cursor.Query != filter.Query || cursor.Status != filter.Status {
			writeError(w, r, 400, "INVALID_MARKER", "invalid pagination marker")
			return
		}
		filter.AfterID = cursor.AfterID
		filter.AfterObserved = cursor.Observed
		// 旧游标只有 ID 位置，切换到观察时间排序时从该排序首页开始。
		if cursor.Version == 1 && filter.Sort == "observed" {
			filter.AfterID = 0
		}
	}
	limit := filter.Limit
	filter.Limit++
	items, err := s.reader.ListProjects(r.Context(), filter)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	response := api.ListProjectsResponse{
		Items: items,
		Limit: limit,
	}
	if len(items) > limit {
		response.Items = items[:limit]
		cursor := projectCursor{
			Version: 2,
			AfterID: items[limit-1].ProjectID,
			Query:   filter.Query,
			Status:  filter.Status,
			Source:  filter.Source,
			Sort:    filter.Sort,
		}
		if filter.AuthorID != 0 {
			cursor.Version = 3
			cursor.AuthorID = filter.AuthorID
		}
		if filter.Sort == "observed" {
			cursor.Observed = items[limit-1].LastObservedAt
		}
		data, _ := json.Marshal(cursor)
		response.NextMarker = base64.RawURLEncoding.EncodeToString(data)
	}
	if response.Items == nil {
		response.Items = []api.ProjectListItemResponse{}
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *server) detail(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	if _, err := queryValues(r); err != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "query parameters are not supported")
		return
	}
	raw := r.PathValue("projectId")
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 || !digits(raw) {
		writeError(w, r, 400, "INVALID_ARGUMENT", "projectId must be a positive int64")
		return
	}
	project, err := s.reader.GetProject(r.Context(), id)
	switch {
	case errors.Is(err, ErrProjectNotFound):
		writeError(w, r, 404, "PROJECT_NOT_FOUND", "project not found")
	case err != nil:
		s.readError(w, r, err)
	default:
		writeJSON(w, http.StatusOK, project)
	}
}

func queryValues(r *http.Request, allowed ...string) (url.Values, error) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, err
	}
	for key, value := range values {
		known := false
		for _, name := range allowed {
			known = known || key == name
		}
		if !known || len(value) != 1 {
			return nil, fmt.Errorf("unknown or repeated query parameter")
		}
	}
	return values, nil
}

func digits(value string) bool {
	if value == "" {
		return false
	}
	for _, c := range value {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

func getOnly(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet {
		return true
	}
	w.Header().Set("Allow", http.MethodGet)
	writeError(w, r, 405, "METHOD_NOT_ALLOWED", "method not allowed")
	return false
}

func (s *server) live(w http.ResponseWriter, r *http.Request) {
	if getOnly(w, r) {
		writeJSON(w, 200, map[string]string{"status": "ok"})
	}
}

func (s *server) ready(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	ctx, cancel := context.WithTimeoutCause(r.Context(), 3*time.Second, errServerQueryTimeout)
	defer cancel()
	if err := s.checkReady(ctx); err != nil {
		writeError(w, r, 503, "SERVICE_UNAVAILABLE", "project storage is unavailable")
		return
	}
	writeJSON(w, 200, map[string]string{"status": "ok"})
}

// checkReady 五秒内复用探针结果，并将并发探针合并为同一次依赖检查。
func (s *server) checkReady(ctx context.Context) error {
	_, err := s.readyCache.load(ctx, "ready", 1, 5*time.Second, func(ctx context.Context) (struct{}, error) {
		checks := []func(context.Context) error{s.reader.Check}
		if s.history != nil {
			checks = append(checks, s.history.CheckHistory)
		}
		if s.exports != nil {
			checks = append(checks, s.exports.CheckExport)
		}
		if s.archiveReports != nil {
			checks = append(checks, s.archiveReports.CheckArchiveEvents)
		}
		for _, check := range checks {
			if err := check(ctx); err != nil {
				return struct{}{}, err
			}
		}
		return struct{}{}, nil
	})
	return err
}

func writeError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	writeJSON(w, status, api.APIErrorResponse{
		Code:      code,
		Message:   message,
		RequestID: w.Header().Get("X-Request-ID"),
	})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Cache-Control", "no-store")
	if status >= 400 {
		w.Header().Del("ETag")
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
