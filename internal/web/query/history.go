package query

import (
	"context"
	"errors"
)

func (s *Reader) GetThumbnail(ctx context.Context, id int64, historyID *int64) (FileReference, error) {
	if s.MirrorImages && historyID == nil {
		var visible bool
		if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM archive.projects WHERE project_id=$1 AND status='active' AND (version IS NOT NULL OR last_observed_at IS NOT NULL))`, id).Scan(&visible); err != nil {
			return FileReference{}, err
		}
		if !visible {
			return FileReference{}, ErrThumbnailNotFound
		}
		return s.image(ctx, id, "thumbnail", ErrThumbnailNotFound)
	}
	return FileReference{}, ErrThumbnailNotFound
}

var ErrAvatarNotFound = errors.New("avatar not found")

func (s *Reader) GetAvatar(ctx context.Context, id int64) (FileReference, error) {
	if !s.MirrorImages {
		return FileReference{}, ErrAvatarNotFound
	}
	var visible bool
	if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM archive.projects
 WHERE author_id=$1 AND status='active' AND (version IS NOT NULL OR last_observed_at IS NOT NULL))`, id).Scan(&visible); err != nil {
		return FileReference{}, err
	}
	if !visible {
		return FileReference{}, ErrAvatarNotFound
	}
	return s.image(ctx, id, "avatar", ErrAvatarNotFound)
}
