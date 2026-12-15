package web

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/web/query"
)

type DiscussionReader interface {
	ListAuthors(context.Context, int64, int) ([]api.UserResponse, error)
	GetUser(context.Context, int64) (api.UserResponse, error)
	GetAvatar(context.Context, int64) (FileReference, error)
	ListComments(context.Context, query.CommentFilter) (api.ListCommentsResponse, error)
}

func (s *server) authors(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	params, err := queryValues(r, "limit", "marker")
	if err != nil || normalizePageLimit(params) != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid author list parameters")
		return
	}
	limit := 20
	if params.Has("limit") {
		limit, _ = strconv.Atoi(params.Get("limit"))
	}
	var after int64
	if marker := params.Get("marker"); marker != "" {
		var data []byte
		if len(marker) <= 64 {
			data, err = base64.RawURLEncoding.DecodeString(marker)
		}
		id, ok := strings.CutPrefix(string(data), "authors:v1:")
		if err != nil || !ok {
			writeError(w, r, 400, "INVALID_MARKER", "invalid author marker")
			return
		}
		after, err = positiveID(id)
		if err != nil {
			writeError(w, r, 400, "INVALID_MARKER", "invalid author marker")
			return
		}
	}
	if s.discussion == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	items, err := s.discussion.ListAuthors(r.Context(), after, limit+1)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	page := api.ListAuthorsResponse{Items: items, Limit: limit}
	if len(items) > limit {
		page.Items = items[:limit]
		page.NextMarker = base64.RawURLEncoding.EncodeToString([]byte("authors:v1:" + strconv.FormatInt(items[limit-1].UserID, 10)))
	}
	writeJSON(w, http.StatusOK, page)
}

func userRequest(w http.ResponseWriter, r *http.Request) (int64, bool) {
	if !getOnly(w, r) {
		return 0, false
	}
	id, idErr := positiveID(r.PathValue("userId"))
	if _, err := queryValues(r); idErr != nil || err != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid userId or query parameters")
		return 0, false
	}
	return id, true
}

func (s *server) user(w http.ResponseWriter, r *http.Request) {
	id, ok := userRequest(w, r)
	if !ok {
		return
	}
	if s.discussion == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	user, err := s.discussion.GetUser(r.Context(), id)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, user)
}

func (s *server) avatar(w http.ResponseWriter, r *http.Request) {
	id, ok := userRequest(w, r)
	if !ok {
		return
	}
	if s.discussion == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	ctx, cancel := context.WithTimeoutCause(r.Context(), s.queryTimeout, errServerQueryTimeout)
	ref, err := s.discussion.GetAvatar(ctx, id)
	cancel()
	if err != nil {
		s.readError(w, r, err)
		return
	}
	s.sendFile(w, r, ref, strconv.FormatInt(id, 10)+"-avatar", "", true, "", true)
}

type commentCursor struct {
	Version   int       `json:"v"`
	ProjectID int64     `json:"projectId"`
	ParentID  int64     `json:"parentId"`
	Order     string    `json:"order"`
	AfterAt   time.Time `json:"afterAt"`
	AfterID   int64     `json:"afterId"`
}

func (s *server) comments(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	projectID, idErr := positiveID(r.PathValue("projectId"))
	params, err := queryValues(r, "limit", "marker")
	if idErr != nil || err != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid projectId or query parameters")
		return
	}
	filter := query.CommentFilter{ProjectID: projectID}
	order := "desc"
	if raw := r.PathValue("commentId"); raw != "" {
		order = "asc"
		filter.ParentID, err = positiveID(raw)
		if err != nil {
			writeError(w, r, 400, "INVALID_ARGUMENT", "commentId must be a positive int64")
			return
		}
	}
	limit := 20
	if params.Has("limit") {
		raw := params.Get("limit")
		limit, err = strconv.Atoi(raw)
		if err != nil || !digits(raw) || limit < 1 || limit > 200 {
			writeError(w, r, 400, "INVALID_ARGUMENT", "limit must be between 1 and 200")
			return
		}
	}
	if marker := params.Get("marker"); marker != "" {
		var cursor commentCursor
		var data []byte
		if len(marker) <= 4096 {
			data, err = base64.RawURLEncoding.DecodeString(marker)
		}
		if err != nil || json.Unmarshal(data, &cursor) != nil || cursor.Version != 1 ||
			cursor.ProjectID != projectID || cursor.ParentID != filter.ParentID || cursor.Order != order || cursor.AfterID <= 0 || cursor.AfterAt.IsZero() {
			writeError(w, r, 400, "INVALID_MARKER", "invalid pagination marker")
			return
		}
		filter.AfterAt, filter.AfterID = cursor.AfterAt, cursor.AfterID
	}
	if s.discussion == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	filter.Limit = limit + 1
	page, err := s.discussion.ListComments(r.Context(), filter)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	page.Limit = limit
	if len(page.Items) > limit {
		page.Items = page.Items[:limit]
		last := page.Items[limit-1]
		cursor := commentCursor{Version: 1, ProjectID: projectID, ParentID: filter.ParentID, Order: order, AfterAt: last.CreatedAt.UTC(), AfterID: last.CommentID}
		data, _ := json.Marshal(cursor)
		page.NextMarker = base64.RawURLEncoding.EncodeToString(data)
	}
	writeJSON(w, http.StatusOK, page)
}
