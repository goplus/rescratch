package archivehttp

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
)

type directService interface {
	PrepareUpload(context.Context, string, string, api.UploadIntent) (api.UploadGrant, error)
	CompleteUpload(context.Context, string, string, string) (api.UploadGrant, error)
}

func (h *storageHTTP) prepare(w http.ResponseWriter, r *http.Request, repo, caller string) error {
	return directBatch(w, r, func(ctx context.Context, item api.UploadIntent) (api.UploadGrant, error) {
		s, ok := h.objects.(directService)
		if !ok {
			return api.UploadGrant{State: "proxy"}, nil
		}
		return s.PrepareUpload(ctx, caller, repo, item)
	})
}
func (h *storageHTTP) complete(w http.ResponseWriter, r *http.Request, repo, caller string) error {
	return directBatch(w, r, func(ctx context.Context, item api.UploadConfirmation) (api.UploadGrant, error) {
		s, ok := h.objects.(directService)
		if !ok {
			return api.UploadGrant{}, archive.ErrUnavailable
		}
		return s.CompleteUpload(ctx, caller, repo, item.ID)
	})
}

// Failure of one object must not discard the other confirmations.
func directBatch[T any](w http.ResponseWriter, r *http.Request, apply func(context.Context, T) (api.UploadGrant, error)) error {
	var items []T
	if !ReadJSON(w, r, &items) || len(items) < 1 || len(items) > 64 {
		return archive.ErrInvalidArgument
	}
	results := make([]api.UploadGrant, len(items))
	// Stay inside the server's 30s response deadline. Slow items are retriable.
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i, item := range items {
		wg.Go(func() {
			result, err := apply(ctx, item)
			if err != nil {
				result = api.UploadGrant{State: "retry"}
				if errors.Is(err, archive.ErrInvalidArgument) || errors.Is(err, archive.ErrHashMismatch) {
					result.State = "rejected"
				}
			}
			results[i] = result
		})
	}
	wg.Wait()
	w.Header().Set("Cache-Control", "no-store")
	WriteJSON(w, http.StatusOK, results)
	return nil
}
