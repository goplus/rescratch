// Package gitserver 将仓库和作品目录的私有接口注册到同一个服务。
package gitserver

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	api "github.com/goplus/rescratch/api/catalog"
	"github.com/goplus/rescratch/internal/gitserver/catalog"
	"github.com/goplus/rescratch/internal/gitserver/repohttp"
	"github.com/goplus/rescratch/internal/gitserver/storage"
)

const CatalogPrefix = "/internal/v1/catalog/projects/"

func NewHandler(service *catalog.Service, objects *storage.Objects, token, importToken string, repos []string) (http.Handler, error) {
	return NewArchiveHandler(service, objects, token, importToken, repos, false)
}

// NewArchiveHandler 可为采集令牌开放新作品归档，显式仓库清单保留原权限。
func NewArchiveHandler(service *catalog.Service, objects *storage.Objects, token, importToken string, repos []string, allowNewProjects bool) (http.Handler, error) {
	if err := storage.ValidateAccessConfig(token, repos, allowNewProjects); err != nil {
		return nil, err
	}
	const importer = "scratch-import"
	credentials := map[string]string{"sync": token}
	if importToken != "" {
		if token == importToken {
			return nil, fmt.Errorf("%w: publisher tokens must differ", storage.ErrInvalidArgument)
		}
		if err := storage.ValidateAccessConfig(importToken, repos, allowNewProjects); err != nil {
			return nil, err
		}
		credentials[importer] = importToken
	}
	access := repohttp.NewAccess(credentials, repos, func(r *http.Request, caller string) string {
		if caller == importer && r.PathValue("operationId") != "" {
			return "use a catalog publication to commit imported projects"
		}
		return ""
	})
	if allowNewProjects {
		access = access.WithNumberedRepositories("sync", catalog.RepoPrefix)
	}
	h := catalogHTTP{service: service, access: access}
	mux := http.NewServeMux()
	mux.Handle(storage.InternalPrefix, storage.NewRepositoryHandler(objects, access))
	const project = CatalogPrefix + "{projectId}"
	mux.HandleFunc("GET "+project+"/sync-state", h.handle(h.state))
	mux.HandleFunc("PUT "+project+"/publications/{publicationId}", h.handle(h.publication))
	mux.HandleFunc("GET "+project+"/publications/{publicationId}", h.handle(h.publication))
	return mux, nil
}

type catalogHTTP struct {
	service *catalog.Service
	access  *repohttp.Access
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
			repohttp.Error(w, 400, "INVALID_ARGUMENT", "invalid project ID", nil)
			return
		}
		if !h.access.Allow(w, r, catalog.RepoID(id), caller, repohttp.ArchiveOperation) {
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		if err := endpoint(w, r.WithContext(ctx), id, caller); err != nil {
			switch {
			case errors.Is(err, catalog.ErrPublicationMismatch):
				repohttp.Error(w, 409, "PUBLICATION_MISMATCH", err.Error(), nil)
			case errors.Is(err, catalog.ErrPublicationNotFound):
				repohttp.Error(w, 404, "PUBLICATION_NOT_FOUND", err.Error(), nil)
			default:
				storage.WriteHTTPError(w, err)
			}
		}
	}
}

func (h catalogHTTP) state(w http.ResponseWriter, r *http.Request, id int64, _ string) error {
	state, err := h.service.ProjectState(r.Context(), id)
	if err == nil {
		repohttp.WriteJSON(w, http.StatusOK, state)
	}
	return err
}

func (h catalogHTTP) publication(w http.ResponseWriter, r *http.Request, id int64, caller string) error {
	key := r.PathValue("publicationId")
	if len(key) > 128 || !storage.ValidIdentifier(key) {
		return storage.ErrInvalidArgument
	}
	if r.Method != http.MethodPut {
		receipt, err := h.service.Receipt(r.Context(), caller, key, id)
		if err == nil {
			repohttp.WriteJSON(w, http.StatusOK, receipt)
		}
		return err
	}
	var p api.Publication
	if !repohttp.ReadJSON(w, r, &p) {
		return storage.ErrInvalidArgument
	}
	receipt, created, err := h.service.Publish(r.Context(), caller, key, id, p)
	if err == nil {
		repohttp.WriteJSON(w, repohttp.CreatedStatus(created), receipt)
	}
	return err
}
