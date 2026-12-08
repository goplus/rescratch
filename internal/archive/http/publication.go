package archivehttp

import (
	"net/http"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
)

func (h catalogHTTP) publication(w http.ResponseWriter, r *http.Request, id int64, caller string) error {
	key := r.PathValue("publicationId")
	if len(key) > 128 || !archive.ValidIdentifier(key) {
		return archive.ErrInvalidArgument
	}
	if r.Method != http.MethodPut {
		// Receipts are keyed by publisher identity. The reader reads sync publications.
		if caller == "reader" {
			caller = "sync"
		}
		receipt, err := h.service.Receipt(r.Context(), caller, key, id)
		if err == nil {
			WriteJSON(w, http.StatusOK, receipt)
		}
		return err
	}
	var p archiveapi.Publication
	if !ReadJSON(w, r, &p) {
		return archive.ErrInvalidArgument
	}
	receipt, created, err := h.service.Publish(r.Context(), caller, key, id, p)
	if err == nil {
		WriteJSON(w, CreatedStatus(created), receipt)
	}
	return err
}
