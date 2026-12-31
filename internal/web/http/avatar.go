package web

import (
	"context"
	"net/http"
	"strconv"
)

type AvatarReader interface {
	GetAvatar(context.Context, int64) (FileReference, error)
}

func userRequest(w http.ResponseWriter, r *http.Request) (int64, bool) {
	if !getOnly(w, r) {
		return 0, false
	}
	id, idErr := positiveID(r.PathValue("userId"))
	if _, err := queryValues(r); idErr != nil || err != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid userId or query parameters")
		return 0, false
	}
	return id, true
}

func (s *server) avatar(w http.ResponseWriter, r *http.Request) {
	id, ok := userRequest(w, r)
	if !ok {
		return
	}
	if s.avatars == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	ctx, cancel := context.WithTimeoutCause(r.Context(), previewTimeout, errServerQueryTimeout)
	ref, err := s.avatars.GetAvatar(ctx, id)
	cancel()
	if err != nil {
		s.readError(w, r, err)
		return
	}
	s.sendFile(w, r, ref, strconv.FormatInt(id, 10)+"-avatar", "", true, "", true)
}
