package archivehttp

import (
	"encoding/json"
	"net/http"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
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
	var parentField json.RawMessage
	switch {
	case body.Mode == archivebase.CommitModeMain && body.ParentCommitID == nil:
		parentField = body.ExpectedHead
	case body.Mode == archivebase.CommitModeDetached && body.ExpectedHead == nil:
		parentField = body.ParentCommitID
	default:
		return archive.ErrInvalidArgument
	}
	request := archive.SnapshotRequest{Mode: body.Mode, Message: body.Message}
	if body.Files == nil || json.Unmarshal(parentField, &request.ParentCommitID) != nil {
		return archive.ErrInvalidArgument
	}
	request.Files = make([]archiveapi.RepositoryFile, 0, len(body.Files))
	for _, file := range body.Files {
		if file.Size == nil {
			return archive.ErrInvalidArgument
		}
		request.Files = append(request.Files, archiveapi.RepositoryFile{Path: file.Path, SHA256: file.SHA256, Size: *file.Size})
	}
	receipt, created, err := h.objects.Snapshots().Commit(r.Context(), repoID, r.PathValue("operationId"), request)
	if err != nil {
		return err
	}
	WriteJSON(w, CreatedStatus(created), receipt)
	return nil
}

func (h *storageHTTP) files(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	files, err := h.objects.Snapshots().ListFiles(r.Context(), repoID, r.PathValue("commitId"))
	if err != nil {
		return err
	}
	WriteJSON(w, http.StatusOK, map[string][]archiveapi.RepositoryFile{"files": files})
	return nil
}
