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
	SaveCommentPage(context.Context, int64, archiveapi.CommentPage) (archiveapi.PageResult, error)
	CurrentVersions(context.Context, []int64) ([]archive.State, error)
	ProjectRepoID(context.Context, int64) (string, error)
	ProjectState(context.Context, int64) (archive.State, error)
	ReadMetrics(context.Context, archive.MetricsBatchReadRequest) (archive.MetricsBatchReadResponse, error)
	Receipt(context.Context, string, string, int64) (archive.PublicationReceipt, error)
	Publish(context.Context, string, string, int64, archive.ProjectPublication) (archive.PublicationReceipt, bool, error)
}

func (h catalogHTTP) metrics(w http.ResponseWriter, r *http.Request, _ int64, caller string) error {
	if caller != "reader" && caller != "sync" {
		Error(w, http.StatusForbidden, "PERMISSION_DENIED", "reader credentials required", nil)
		return nil
	}
	var in archiveapi.MetricsBatchReadRequest
	if !ReadJSON(w, r, &in) {
		return archive.ErrInvalidArgument
	}
	result, err := h.service.ReadMetrics(r.Context(), archive.MetricsBatchReadRequest{ProjectIDs: in.ProjectIDs, From: in.From, To: in.To, Fields: in.Fields, Limit: in.Limit, Cursor: in.Cursor})
	if err == nil {
		WriteJSON(w, http.StatusOK, result)
	}
	return err
}

type catalogHTTP struct {
	metadataOnly bool
	service      projectService
	access       *Access
}

func (h catalogHTTP) handle(timeout time.Duration, endpoint func(http.ResponseWriter, *http.Request, int64, string) error) http.HandlerFunc {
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
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		if err := endpoint(w, r.WithContext(ctx), id, caller); err != nil {
			writeErr(w, err)
		}
	}
}

func (h catalogHTTP) state(w http.ResponseWriter, r *http.Request, id int64, _ string) error {
	if r.URL.Query().Get("view") == "repo" {
		repo, err := h.service.ProjectRepoID(r.Context(), id)
		if err == nil {
			WriteJSON(w, http.StatusOK, archiveapi.ProjectRepo{ProjectID: id, RepoID: repo})
		}
		return err
	}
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

// 既有版本的素材修复独立于作品观察，不能凭文件名新增源码中不存在的引用。
func (h catalogHTTP) asset(w http.ResponseWriter, r *http.Request, id int64, caller string) error {
	service, ok := h.service.(interface {
		VersionAsset(context.Context, int64, string, string, *archiveapi.Object) (archiveapi.AssetReceipt, error)
	})
	if !ok {
		return archive.ErrUnavailable
	}
	var obj *archiveapi.Object
	if r.Method == http.MethodPut {
		if caller != "sync" {
			Error(w, 403, "PERMISSION_DENIED", "publisher required", nil)
			return nil
		}
		if !ReadJSON(w, r, &obj) || obj == nil {
			return archive.ErrInvalidArgument
		}
	}
	out, err := service.VersionAsset(r.Context(), id, r.PathValue("versionId"), r.PathValue("assetName"), obj)
	if err == nil {
		WriteJSON(w, http.StatusOK, out)
	}
	return err
}

func (h catalogHTTP) currentVersions(w http.ResponseWriter, r *http.Request) {
	caller := h.access.Authenticate(w, r)
	if caller == "" {
		return
	}
	if caller != "reader" && caller != "sync" {
		Error(w, http.StatusForbidden, "PERMISSION_DENIED", "reader credentials required", nil)
		return
	}
	var ids []int64
	if !ReadJSON(w, r, &ids) || len(ids) == 0 || len(ids) > 64 {
		writeErr(w, archive.ErrInvalidArgument)
		return
	}
	seen := map[int64]bool{}
	for _, id := range ids {
		if id <= 0 || seen[id] {
			writeErr(w, archive.ErrInvalidArgument)
			return
		}
		seen[id] = true
		if !h.access.Allow(w, r, archive.ProjectRepoID(id), caller, ArchiveOperation) {
			return
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	states, err := h.service.CurrentVersions(ctx, ids)
	if err != nil {
		writeErr(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, mapValues(states, stateDTO))
}
