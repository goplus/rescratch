package archivehttp

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
)

const CatalogPrefix = "/internal/v1/catalog/projects/"

type workCatalog interface {
	projectService
	LatestMetadata(context.Context, int64) (archiveapi.WorkMetadata, error)
}

func NewArchive(service workCatalog, objects objectService, db WorkStore, store WorkObjects, token, reader string) (http.Handler, error) {
	works, err := NewWorks(db, store, token, reader)
	if err != nil {
		return nil, err
	}
	access := NewAccess(map[string]string{"sync": token, "reader": reader})
	h := catalogHTTP{mirror: mirrors(store), service: service, access: access}
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+CatalogPrefix+"{projectId}/metadata", h.handle(10*time.Second, func(w http.ResponseWriter, r *http.Request, id int64, _ string) error {
		m, err := service.LatestMetadata(r.Context(), id)
		if err == nil {
			WriteJSON(w, 200, m)
		}
		return err
	}))
	mux.Handle(archiveapi.WorksPath, works)
	mux.Handle(archiveapi.CurrentVersionsPath, works)
	files := &storageHTTP{objects: objects, access: access, idleTimeout: objectIdleTimeout}
	const repo = InternalPrefix + "{repoId}"
	mux.HandleFunc("GET "+repo+"/objects/{sha256}", files.handle(files.object))
	const catalogTimeout = 10 * time.Second

	const project = CatalogPrefix + "{projectId}"
	const metrics = "/internal/v1/catalog/metrics/batch-read"
	mux.HandleFunc("POST "+metrics, func(w http.ResponseWriter, r *http.Request) {
		caller := access.Authenticate(w, r)
		if caller == "" {
			return
		}
		if caller != "reader" && caller != "sync" {
			Error(w, http.StatusForbidden, "PERMISSION_DENIED", "reader credentials required", nil)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		var in archiveapi.MetricsBatchReadRequest
		if !ReadJSON(w, r, &in) {
			writeErr(w, archive.ErrInvalidArgument)
			return
		}
		result, err := service.ReadMetrics(ctx, archive.MetricsBatchReadRequest{ProjectIDs: in.ProjectIDs, From: in.From, To: in.To, Fields: in.Fields, Limit: in.Limit, Cursor: in.Cursor})
		if err != nil {
			writeErr(w, err)
			return
		}
		WriteJSON(w, http.StatusOK, result)
	})
	// 作者请求可能包含头像上传，给服务端 30 秒写入期限留出响应时间。
	mux.HandleFunc("PUT "+project+"/author", h.handle(25*time.Second, h.author))
	mux.HandleFunc("POST "+project+"/comments", h.handle(catalogTimeout, h.comments))
	mux.HandleFunc("GET "+project+"/sync-state", h.handle(catalogTimeout, h.state))
	mux.HandleFunc("PUT "+project+"/publications/{publicationId}", h.handle(catalogTimeout, h.publication))
	mux.HandleFunc("GET "+project+"/publications/{publicationId}", h.handle(catalogTimeout, h.publication))
	return mux, nil
}

const InternalPrefix = "/internal/v1/repos/"

const objectIdleTimeout = 30 * time.Second

func validateToken(field, token string) error {
	if token == "" || strings.ContainsAny(token, " \r\n\t") {
		return fmt.Errorf("%w: token configured by %s must be set and contain no whitespace", archive.ErrInvalidArgument, field)
	}
	return nil
}

type storageHTTP struct {
	objects     objectService
	access      *Access
	idleTimeout time.Duration
}

type repositoryEndpoint func(w http.ResponseWriter, r *http.Request, repoID, caller string) error

func (h *storageHTTP) handle(endpoint repositoryEndpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller := h.access.Authenticate(w, r)
		if caller == "" {
			return
		}
		repoID := r.PathValue("repoId")
		if !archive.ValidIdentifier(repoID) {
			writeErr(w, archive.ErrInvalidArgument)
			return
		}
		if !matchesNumberedRepo(repoID, archive.ProjectRepoPrefix) {
			Error(w, 403, "PERMISSION_DENIED", "repository access denied", nil)
			return
		}
		if err := endpoint(w, r, repoID, caller); err != nil {
			writeErr(w, err)
		}
	}
}
