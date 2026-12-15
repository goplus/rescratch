package archivehttp

import (
	"context"
	"net/http"
	"strconv"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
)

type projectService interface {
	SaveAuthor(context.Context, int64, archiveapi.Author) (archiveapi.AuthorResult, error)
	SaveCommenterAvatar(context.Context, int64, int64, []byte) error
	SaveCommentPage(context.Context, int64, archiveapi.CommentPage) (archiveapi.PageResult, error)
	ProjectState(context.Context, int64) (archive.State, error)
	Receipt(context.Context, string, string, int64) (archive.PublicationReceipt, error)
	Publish(context.Context, string, string, int64, archive.ProjectPublication) (archive.PublicationReceipt, bool, error)
}
type catalogHTTP struct {
	service projectService
	access  *Access
}

func (h catalogHTTP) handle(endpoint func(http.ResponseWriter, *http.Request, int64, string) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller := h.access.Authenticate(w, r)
		if caller == "" {
			return
		}
		raw := r.PathValue("projectId")
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 || strconv.FormatInt(id, 10) != raw {
			Error(w, 400, "INVALID_ARGUMENT", "invalid project ID", nil)
			return
		}
		if !h.access.Allow(w, r, archive.ProjectRepoID(id), caller, ArchiveOperation) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		if err := endpoint(w, r.WithContext(ctx), id, caller); err != nil {
			writeErr(w, err)
		}
	}
}

func (h catalogHTTP) state(w http.ResponseWriter, r *http.Request, id int64, _ string) error {
	state, err := h.service.ProjectState(r.Context(), id)
	if err == nil {
		WriteJSON(w, http.StatusOK, stateDTO(state))
	}
	return err
}

func (h catalogHTTP) author(w http.ResponseWriter, r *http.Request, id int64, caller string) error {
	if caller != "sync" {
		Error(w, 403, "PERMISSION_DENIED", "sync publisher required", nil)
		return nil
	}
	var a archiveapi.Author
	if !ReadJSON(w, r, &a) {
		return archive.ErrInvalidArgument
	}
	result, err := h.service.SaveAuthor(r.Context(), id, a)
	if err != nil {
		return err
	}
	WriteJSON(w, http.StatusOK, result)
	return nil
}

func (h catalogHTTP) commenterAvatar(w http.ResponseWriter, r *http.Request, id int64, caller string) error {
	if caller != "sync" {
		Error(w, 403, "PERMISSION_DENIED", "sync publisher required", nil)
		return nil
	}
	raw := r.PathValue("userId")
	uid, err := strconv.ParseInt(raw, 10, 64)
	var upload archiveapi.AvatarUpload
	if err != nil || uid <= 0 || strconv.FormatInt(uid, 10) != raw || !ReadJSON(w, r, &upload) || len(upload.Avatar) == 0 {
		return archive.ErrInvalidArgument
	}
	if err := h.service.SaveCommenterAvatar(r.Context(), id, uid, upload.Avatar); err != nil {
		return err
	}
	WriteJSON(w, http.StatusOK, struct{}{})
	return nil
}

func (h catalogHTTP) comments(w http.ResponseWriter, r *http.Request, id int64, caller string) error {
	if caller != "sync" {
		Error(w, 403, "PERMISSION_DENIED", "sync publisher required", nil)
		return nil
	}
	var page archiveapi.CommentPage
	if !ReadJSON(w, r, &page) {
		return archive.ErrInvalidArgument
	}
	result, err := h.service.SaveCommentPage(r.Context(), id, page)
	if err != nil {
		return err
	}
	WriteJSON(w, http.StatusOK, result)
	return nil
}
