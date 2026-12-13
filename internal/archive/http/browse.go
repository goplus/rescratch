package archivehttp

import (
	"context"
	"net/http"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/archive"
)

func (h *storageHTTP) registerBrowse(mux *http.ServeMux, managed bool) {
	root := partnerPrefix + "public/repos"
	if managed {
		root = partnerPrefix + "apps/{app}/repos"
	}
	commit := root + "/{repoId}/commits/{commitId}"
	register := func(path string, handler func(http.ResponseWriter, *http.Request) error) {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("X-Request-ID", uuid.NewString())
			if managed {
				ctx, cancel := context.WithTimeout(r.Context(), jsonRequestTimeout)
				_, err := h.managedApp(r.WithContext(ctx))
				cancel()
				if err != nil {
					writeErr(w, err)
					return
				}
			}
			if err := handler(w, r); err != nil {
				writeErr(w, err)
			}
		})
	}
	register(root, h.browse)
	register(root+"/{repoId}/history", h.browse)
	register(commit+"/files", h.browseCommit(h.files, false))
	register(commit+"/file", h.browseCommit(h.file, true))
}

func (h *storageHTTP) browse(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := context.WithTimeout(r.Context(), jsonRequestTimeout)
	defer cancel()
	repo := r.PathValue("repoId")
	q := r.URL.Query()
	after, start := q.Get("after"), q.Get("start")
	for _, s := range []string{repo, after, start} {
		if s != "" && (!archive.ValidIdentifier(s) || len(s) > 128) {
			return archive.ErrInvalidArgument
		}
	}
	if repo == "" {
		if len(q.Get("q")) > 128 {
			return archive.ErrInvalidArgument
		}
		items, err := h.partners.BrowseRepositories(ctx, r.PathValue("app"), after, q.Get("q"))
		if err != nil {
			return err
		}
		next := ""
		if len(items) > 50 {
			items = items[:50]
			next = items[49].ID
		}
		WriteJSON(w, 200, map[string]any{"items": items, "next": next})
		return nil
	}
	head, items, err := h.partners.BrowseHistory(ctx, r.PathValue("app"), repo, start)
	if err != nil {
		return err
	}
	WriteJSON(w, 200, map[string]any{"head": head, "items": items})
	return nil
}

func (h *storageHTTP) browseCommit(endpoint repositoryEndpoint, attachment bool) func(http.ResponseWriter, *http.Request) error {
	return func(w http.ResponseWriter, r *http.Request) error {
		ctx, cancel := context.WithTimeout(r.Context(), jsonRequestTimeout)
		defer cancel()
		repo, commit := r.PathValue("repoId"), r.PathValue("commitId")
		if !archive.ValidIdentifier(repo) || !archive.ValidIdentifier(commit) || len(repo) > 128 || len(commit) > 128 {
			return archive.ErrInvalidArgument
		}
		if err := h.partners.CheckBrowseCommit(ctx, r.PathValue("app"), repo, commit); err != nil {
			return err
		}
		if attachment {
			w.Header().Set("Content-Disposition", "attachment")
		} else {
			r = r.WithContext(ctx)
		}
		return endpoint(w, r, repo, "")
	}
}
