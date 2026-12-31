package web

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/web/query"
)

type HistoryFilter = query.HistoryFilter
type HistoryItem = query.HistoryItem
type Revision = query.Revision

var ErrVersionNotFound = query.ErrVersionNotFound
var ErrHistoryNotFound = query.ErrHistoryNotFound
var ErrThumbnailNotFound = query.ErrThumbnailNotFound
var ErrAssetNotFound = query.ErrAssetNotFound
var ErrAmbiguousVersion = query.ErrAmbiguousVersion
var ErrStorageUnavailable = query.ErrStorageUnavailable
var ErrArchivedObjectLost = query.ErrArchivedObjectLost
var versionPattern = regexp.MustCompile(`^[0-9a-f]{8,64}$`)

// HistoryReader 读取业务历史和不可变对象引用，不创建文件或推进 refs。
type HistoryReader interface {
	ListProjectVersions(context.Context, int64, HistoryFilter) ([]HistoryItem, error)
	ResolveRevision(context.Context, int64, Revision) (api.ResolveRevisionResponse, error)
	GetHistoryEvent(context.Context, int64, int64) (api.ProjectHistoryDetailResponse, error)
	GetVersion(context.Context, int64, string, int64) (api.ProjectVersionDetailResponse, error)
	GetVersionSource(context.Context, int64, string, int64) (SourceReference, error)
	GetVersionAsset(context.Context, int64, string, string, int64) (FileReference, error)
	GetThumbnail(context.Context, int64, *int64) (FileReference, error)
	CheckHistory(context.Context) error
}

type historyCursor struct {
	Version             int       `json:"v"`
	ProjectID           int64     `json:"projectId"`
	Date                string    `json:"date"`
	BeforeAt            time.Time `json:"beforeAt"`
	BeforeObservationID int64     `json:"beforeObservationId"`
}

func positiveID(raw string) (int64, error) {
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 || !digits(raw) {
		return 0, errors.New("invalid positive ID")
	}
	return id, nil
}

func historyDate(raw string) bool {
	if len(raw) != 10 {
		return false
	}
	date, err := time.Parse("2006-01-02", raw)
	return err == nil && date.Year() >= 1
}

func parseRevision(raw string) (Revision, error) {
	switch {
	case raw == "":
		return Revision{}, nil
	case strings.HasPrefix(raw, "~"):
		n, err := strconv.ParseInt(raw[1:], 10, 64)
		if err == nil && digits(raw[1:]) && n >= 0 {
			return Revision{Offset: n}, nil
		}
	case strings.HasPrefix(raw, "@{") && strings.HasSuffix(raw, "}"):
		at, err := time.Parse(time.RFC3339Nano, raw[2:len(raw)-1])
		if err == nil && at.UTC().Year() >= 1 {
			at = at.UTC()
			return Revision{At: &at}, nil
		}
	case strings.HasPrefix(raw, "@") && versionPattern.MatchString(raw[1:]):
		return Revision{Prefix: raw[1:]}, nil
	}
	return Revision{}, errors.New("invalid revision")
}

func (s *server) historyList(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	id, err := positiveID(r.PathValue("projectId"))
	params, paramErr := queryValues(r, "date", "limit", "marker")
	if err != nil || paramErr != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid project or query parameters")
		return
	}
	filter := HistoryFilter{Date: params.Get("date"), Limit: 50}
	if _, ok := params["date"]; ok && !historyDate(filter.Date) {
		writeError(w, r, 400, "INVALID_ARGUMENT", "date must be YYYY-MM-DD in UTC")
		return
	}
	if raw, ok := params["limit"]; ok {
		n, e := strconv.Atoi(raw[0])
		if e != nil || !digits(raw[0]) || n < 1 || n > 200 {
			writeError(w, r, 400, "INVALID_ARGUMENT", "limit must be between 1 and 200")
			return
		}
		filter.Limit = n
	}
	if marker := params.Get("marker"); marker != "" {
		if len(marker) > 4096 {
			writeError(w, r, 400, "INVALID_MARKER", "invalid history pagination marker")
			return
		}
		var c historyCursor
		data, e := base64.RawURLEncoding.DecodeString(marker)
		if e != nil || json.Unmarshal(data, &c) != nil || c.Version != 2 || c.ProjectID != id || c.Date != filter.Date || c.BeforeObservationID <= 0 || c.BeforeAt.IsZero() || c.BeforeAt.UTC().Year() < 1 {
			writeError(w, r, 400, "INVALID_MARKER", "invalid history pagination marker")
			return
		}
		filter.BeforeAt, filter.BeforeObservationID = c.BeforeAt, c.BeforeObservationID
	}
	if s.history == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	limit := filter.Limit
	filter.Limit++
	items, err := s.history.ListProjectVersions(r.Context(), id, filter)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	response := api.ListProjectVersionsResponse{Items: make([]api.VersionHistoryItemResponse, 0, min(len(items), limit)), Limit: limit}
	if len(items) > limit {
		last := items[limit-1]
		data, _ := json.Marshal(historyCursor{Version: 2, ProjectID: id, Date: filter.Date, BeforeAt: last.ObservedAt, BeforeObservationID: last.ObservationID})
		response.NextMarker = base64.RawURLEncoding.EncodeToString(data)
		items = items[:limit]
	}
	for _, item := range items {
		response.Items = append(response.Items, item.VersionHistoryItemResponse)
	}
	writeJSON(w, 200, response)
}

func (s *server) resolve(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	id, err := positiveID(r.PathValue("projectId"))
	params, paramErr := queryValues(r, "rev")
	if err != nil || paramErr != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid project or query parameters")
		return
	}
	rev, err := parseRevision(params.Get("rev"))
	if err != nil {
		writeError(w, r, 400, "INVALID_REVISION", "invalid revision syntax")
		return
	}
	if s.history == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	result, err := s.history.ResolveRevision(r.Context(), id, rev)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	writeJSON(w, 200, result)
}

func (s *server) historyDetail(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	id, err := positiveID(r.PathValue("projectId"))
	historyID, hErr := positiveID(r.PathValue("historyId"))
	_, qErr := queryValues(r)
	if err != nil || hErr != nil || qErr != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid project, history or query parameters")
		return
	}
	if s.history == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	ctx, cancel := context.WithTimeoutCause(r.Context(), s.queryTimeout, errServerQueryTimeout)
	defer cancel()
	result, err := s.history.GetHistoryEvent(ctx, id, historyID)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	writeJSON(w, 200, result)
}

func optionalHistoryID(params url.Values) (int64, error) {
	if value, ok := params["historyId"]; ok {
		return positiveID(value[0])
	}
	return 0, nil
}

func (s *server) versionRequest(w http.ResponseWriter, r *http.Request) (int64, string, int64, bool) {
	if !getOnly(w, r) {
		return 0, "", 0, false
	}
	id, err := positiveID(r.PathValue("projectId"))
	prefix := r.PathValue("versionId")
	params, qErr := queryValues(r, "historyId")
	historyID, hErr := optionalHistoryID(params)
	if err != nil || !versionPattern.MatchString(prefix) || qErr != nil || hErr != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid project, version or query parameters")
		return 0, "", 0, false
	}
	return id, prefix, historyID, true
}

func (s *server) versionDetail(w http.ResponseWriter, r *http.Request) {
	id, prefix, historyID, ok := s.versionRequest(w, r)
	if !ok {
		return
	}
	if s.history == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	ctx, cancel := context.WithTimeoutCause(r.Context(), s.queryTimeout, errServerQueryTimeout)
	defer cancel()
	detail, err := s.history.GetVersion(ctx, id, prefix, historyID)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	writeJSON(w, 200, detail)
}

func (s *server) readError(w http.ResponseWriter, r *http.Request, err error) {
	for _, item := range []struct {
		err           error
		code, message string
		status        int
	}{
		{query.ErrMirrorDigest, "ASSET_HASH_MISMATCH", "mirror asset hash mismatch", 502},
		{ErrStorageUnavailable, "SERVICE_UNAVAILABLE", "project storage is unavailable", 503},
		{ErrProjectNotFound, "PROJECT_NOT_FOUND", "project not found", 404},
		{ErrVersionNotFound, "VERSION_NOT_FOUND", "version not found", 404},
		{ErrHistoryNotFound, "HISTORY_NOT_FOUND", "history event not found", 404},
		{query.ErrHistorySnapshotUnavailable, "HISTORY_SNAPSHOT_UNAVAILABLE", "historical asset availability is unavailable", 409},
		{ErrAssetNotFound, "ASSET_NOT_FOUND", "asset not found", 404},
		{ErrThumbnailNotFound, "THUMBNAIL_NOT_FOUND", "thumbnail not found", 404},
		{query.ErrUserNotFound, "USER_NOT_FOUND", "user not found", 404},
		{query.ErrAvatarNotFound, "AVATAR_NOT_FOUND", "avatar not found", 404},
		{ErrAmbiguousVersion, "AMBIGUOUS_VERSION_PREFIX", "version prefix matches multiple versions", 409},
		{ErrCollectionRunNotFound, "COLLECTION_RUN_NOT_FOUND", "collection run not found", 404},
		{errInvalidReportQuery, "INVALID_ARGUMENT", "invalid report query", 400},
		{errInvalidReportMarker, "INVALID_MARKER", "invalid report marker", 400},
	} {
		if errors.Is(err, item.err) {
			writeError(w, r, item.status, item.code, item.message)
			return
		}
	}
	// The Sync client retries every 5xx. Web preserves the distinction between
	// an unknown internal error and a known dependency failure.
	var remote interface{ HTTPStatus() int }
	var status int
	if errors.As(err, &remote) {
		status = remote.HTTPStatus()
	}
	if errors.Is(err, ErrArchivedObjectLost) || status == http.StatusNotFound {
		writeJSON(w, 503, api.APIErrorResponse{Code: "SERVICE_UNAVAILABLE", Message: "archived object is unavailable", RequestID: w.Header().Get("X-Request-ID"), Details: map[string]string{"reason": "ARCHIVED_OBJECT_LOST"}})
		return
	}
	if status != http.StatusInternalServerError && archiveapi.IsUnavailable(err) {
		writeError(w, r, 503, "SERVICE_UNAVAILABLE", "project storage is unavailable")
		return
	}
	slog.Error("web query failed", "requestId", w.Header().Get("X-Request-ID"), "error", err)
	writeError(w, r, 500, "INTERNAL_ERROR", "internal server error")
}
