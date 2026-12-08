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
	ProjectState(context.Context, int64) (archiveapi.State, error)
	Receipt(context.Context, string, string, int64) (archiveapi.Receipt, error)
	Publish(context.Context, string, string, int64, archiveapi.Publication) (archiveapi.Receipt, bool, error)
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
		WriteJSON(w, http.StatusOK, state)
	}
	return err
}
