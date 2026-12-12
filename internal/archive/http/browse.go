package archivehttp

import (
	"context"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/archive"
)

func (h *storageHTTP) registerBrowse(mux *http.ServeMux) {
	const root = partnerPrefix + "public/repos"
	for _, path := range []string{root, root + "/{repoId}/history", root + "/{repoId}/commits/{commitId}/files", root + "/{repoId}/commits/{commitId}/file"} {
		mux.HandleFunc("GET "+path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.Header().Set("X-Request-ID", uuid.NewString())
			if err := h.browse(w, r); err != nil {
				writeErr(w, err)
			}
		})
	}
}

func (h *storageHTTP) browse(w http.ResponseWriter, r *http.Request) error {
	ctx, cancel := context.WithTimeout(r.Context(), jsonRequestTimeout)
	defer cancel()
	repo, commit := r.PathValue("repoId"), r.PathValue("commitId")
	q := r.URL.Query()
	after, start := q.Get("after"), q.Get("start")
	for _, s := range []string{repo, commit, after, start} {
		if s != "" && (!archive.ValidIdentifier(s) || len(s) > 128) {
			return archive.ErrInvalidArgument
		}
	}
	if repo == "" {
		if len(q.Get("q")) > 128 {
			return archive.ErrInvalidArgument
		}
		items, err := h.partners.PublicRepositories(ctx, after, q.Get("q"))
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
	if commit == "" {
		head, items, err := h.partners.PublicHistory(ctx, repo, start)
		if err != nil {
			return err
		}
		WriteJSON(w, 200, map[string]any{"head": head, "items": items})
		return nil
	}
	if err := h.partners.CheckPublicCommit(ctx, repo, commit); err != nil {
		return err
	}
	if strings.HasSuffix(r.Pattern, "/file") {
		w.Header().Set("Content-Disposition", "attachment")
		return h.file(w, r, repo, "")
	}
	return h.files(w, r.WithContext(ctx), repo, "")
}
