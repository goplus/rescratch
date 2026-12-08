package archivehttp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/goplus/rescratch/internal/archive"
)

func writeErr(w http.ResponseWriter, err error) {
	status, code, message := 500, "INTERNAL_ERROR", "internal server error"
	var details map[string]any
	switch {
	case errors.Is(err, archive.ErrInvalidArgument):
		status, code, message = 400, "INVALID_ARGUMENT", archive.ErrInvalidArgument.Error()
	case errors.Is(err, archive.ErrHashMismatch):
		status, code, message = 400, "OBJECT_HASH_MISMATCH", archive.ErrHashMismatch.Error()
	case errors.Is(err, archive.ErrRepoAbsent):
		status, code, message = 404, "REPO_NOT_FOUND", archive.ErrRepoAbsent.Error()
	case errors.Is(err, archive.ErrObjectAbsent):
		status, code, message = 404, "OBJECT_NOT_FOUND", archive.ErrObjectAbsent.Error()
	case errors.Is(err, archive.ErrCommitAbsent):
		status, code, message = 404, "COMMIT_NOT_FOUND", archive.ErrCommitAbsent.Error()
	case errors.Is(err, archive.ErrFileAbsent):
		status, code, message = 404, "FILE_NOT_FOUND", archive.ErrFileAbsent.Error()
	case errors.Is(err, archive.ErrObjectRequired):
		status, code, message = 409, "OBJECT_REQUIRED", archive.ErrObjectRequired.Error()
	case errors.Is(err, archive.ErrOperationMismatch):
		status, code, message = 409, "OPERATION_MISMATCH", archive.ErrOperationMismatch.Error()
	case errors.Is(err, archive.ErrStaleHead):
		status, code, message = 409, "REF_CONFLICT", archive.ErrStaleHead.Error()
		var current *archive.CommitID
		var conflict *archive.RefConflict
		if errors.As(err, &conflict) {
			current = conflict.CurrentHead
		}
		details = map[string]any{"currentHead": current}
	case errors.Is(err, archive.ErrPublicationMismatch):
		status, code, message = 409, "PUBLICATION_MISMATCH", archive.ErrPublicationMismatch.Error()
	case errors.Is(err, archive.ErrPublicationAbsent):
		status, code, message = 404, "PUBLICATION_NOT_FOUND", archive.ErrPublicationAbsent.Error()
	case errors.Is(err, archive.ErrUnavailable), errors.Is(err, context.DeadlineExceeded):
		status, code, message = 503, "STORAGE_UNAVAILABLE", archive.ErrUnavailable.Error()
	}
	if status >= 500 {
		slog.Error("archive request failed", "requestId", w.Header().Get("X-Request-ID"), "error", err)
	}
	Error(w, status, code, message, details)
}

func Error(w http.ResponseWriter, status int, code, message string, details map[string]any) {
	WriteJSON(w, status, struct {
		Code      string         `json:"code"`
		Message   string         `json:"message"`
		RequestID string         `json:"requestId"`
		Details   map[string]any `json:"details,omitempty"`
	}{code, message, w.Header().Get("X-Request-ID"), details})
}
