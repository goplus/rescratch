package archivehttp

import (
	"net/http"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
)

func (h *storageHTTP) create(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	if r.ContentLength != 0 {
		return archive.ErrInvalidArgument
	}
	created, err := h.objects.Snapshots().CreateRepository(r.Context(), repoID)
	if err != nil {
		return err
	}
	WriteJSON(w, CreatedStatus(created), map[string]string{"repoId": repoID})
	return nil
}

func (h *storageHTTP) head(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	head, err := h.objects.Snapshots().MainHead(r.Context(), repoID)
	if err != nil {
		return err
	}
	WriteJSON(w, http.StatusOK, map[string]*string{"commitId": head})
	return nil
}

func (h *storageHTTP) commit(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	var body archiveapi.CommitRequest
	if !ReadJSON(w, r, &body) {
		return archive.ErrInvalidArgument
	}
	request, err := snapshotRequest(body)
	if err != nil {
		return err
	}
	receipt, created, err := h.objects.Snapshots().Commit(r.Context(), repoID, r.PathValue("operationId"), request)
	if err != nil {
		return err
	}
	WriteJSON(w, CreatedStatus(created), archiveapi.CommitReceipt(receipt))
	return nil
}

func (h *storageHTTP) files(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	files, err := h.objects.Snapshots().ListFiles(r.Context(), repoID, r.PathValue("commitId"))
	if err != nil {
		return err
	}
	WriteJSON(w, http.StatusOK, map[string][]archiveapi.RepositoryFile{"files": mapValues(files, func(f archive.File) archiveapi.RepositoryFile { return archiveapi.RepositoryFile(f) })})
	return nil
}
