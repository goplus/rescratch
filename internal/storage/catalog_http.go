package storage

import (
	"database/sql"
	"errors"
	"net/http"
	"strconv"

	"github.com/goplus/rescratch/api/catalog"
)

func (h *storageHTTP) catalogRoutes(mux *http.ServeMux) {
	const project = CatalogPrefix + "{projectId}"
	mux.HandleFunc("GET "+project+"/sync-state", h.handleJSON(h.state))
	mux.HandleFunc("PUT "+project+"/publications/{publicationId}", h.handleJSON(h.publication))
	mux.HandleFunc("GET "+project+"/publications/{publicationId}", h.handleJSON(h.publication))
}
func (h *storageHTTP) state(w http.ResponseWriter, r *http.Request, _ string) error {
	id, _ := strconv.ParseInt(r.PathValue("projectId"), 10, 64)
	state, err := h.objects.snapshots.ProjectState(r.Context(), id)
	if err == nil {
		writeJSON(w, 200, state)
	}
	return err
}
func (h *storageHTTP) publication(w http.ResponseWriter, r *http.Request, _ string) error {
	key := r.PathValue("publicationId")
	if len(key) > 128 || !identifierPattern.MatchString(key) {
		return ErrInvalidArgument
	}
	id, _ := strconv.ParseInt(r.PathValue("projectId"), 10, 64)
	publisher := r.Context().Value(publisherKey{}).(string)
	if r.Method == http.MethodGet {
		project, _, receipt, err := publicationReceipt(r.Context(), h.objects.snapshots.db, publisher, key)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && project != id) {
			return errPublicationNotFound
		}
		if err == nil {
			writeJSON(w, 200, receipt)
		}
		return err
	}
	var p catalog.Publication
	if err := decodeJSON(w, r, &p); err != nil {
		return err
	}
	receipt, created, err := h.objects.publish(r.Context(), publisher, key, id, p)
	if err == nil {
		writeJSON(w, createdStatus(created), receipt)
	}
	return err
}
