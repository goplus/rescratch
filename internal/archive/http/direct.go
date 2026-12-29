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

func (h *storageHTTP) multiRepo(endpoint repositoryEndpoint) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller := h.access.Authenticate(w, r)
		if caller == "" {
			return
		}
		if err := endpoint(w, r, "", caller); err != nil {
			writeErr(w, err)
		}
	}
}

func (h *storageHTTP) prepare(w http.ResponseWriter, r *http.Request, repo, caller string) error {
	return directBatch(w, r, repo, func(item api.UploadIntent) string { return item.Repo }, h.access, caller, func(ctx context.Context, repo string, item api.UploadIntent) (api.UploadGrant, error) {
		s, ok := h.objects.(directService)
		if !ok {
			return api.UploadGrant{State: "proxy"}, nil
		}
		return s.PrepareUpload(ctx, caller, repo, item)
	})
}
func (h *storageHTTP) complete(w http.ResponseWriter, r *http.Request, repo, caller string) error {
	return directBatch(w, r, repo, func(item api.UploadConfirmation) string { return item.Repo }, h.access, caller, func(ctx context.Context, repo string, item api.UploadConfirmation) (api.UploadGrant, error) {
		s, ok := h.objects.(directService)
		if !ok {
			return api.UploadGrant{}, archive.ErrUnavailable
		}
		return s.CompleteUpload(ctx, caller, repo, item.ID)
	})
}

// Failure of one object must not discard the other confirmations.
func directBatch[T any](w http.ResponseWriter, r *http.Request, repo string, repository func(T) string, access *Access, caller string, apply func(context.Context, string, T) (api.UploadGrant, error)) error {
	var items []T
	if !ReadJSON(w, r, &items) || len(items) < 1 || len(items) > 64 {
		return archive.ErrInvalidArgument
	}
	// Authorize every target before any side effects. Never trust a repo override.
	repos := make([]string, len(items))
	for i, item := range items {
		target := repository(item)
		if repo != "" {
			if target != "" && target != repo {
				return archive.ErrInvalidArgument
			}
			target = repo
		} else {
			if !archive.ValidIdentifier(target) {
				return archive.ErrInvalidArgument
			}
			if !access.Allow(w, r, target, caller, ArchiveOperation) {
				return nil
			}
		}
		repos[i] = target
	}
	results := make([]api.UploadGrant, len(items))
	// Stay inside the server's 30s response deadline. Slow items are retriable.
	ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i, item := range items {
		wg.Go(func() {
			result, err := apply(ctx, repos[i], item)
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
