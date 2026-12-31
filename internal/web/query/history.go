package query

import (
	"context"
)

func (s *Reader) GetThumbnail(ctx context.Context, id int64, historyID *int64) (FileReference, error) {
	if s.MirrorImages && historyID == nil {
		var visible bool
		if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM archive.projects a LEFT JOIN mirror.projects p USING(project_id) WHERE a.project_id=$1 AND coalesce(p.status,'active')='active')`, id).Scan(&visible); err != nil {
			return FileReference{}, err
		}
		if !visible {
			return FileReference{}, ErrThumbnailNotFound
		}
		return s.image(ctx, id, "thumbnail", ErrThumbnailNotFound)
	}
	const query = `WITH event AS (SELECT h.observed_at,o.publisher_id,o.thumbnail_blob_id
 FROM mirror.version_history h JOIN mirror.observations o USING (observation_id,project_id) WHERE h.project_id=$1 AND h.history_id=$2)
 , attachment AS (SELECT CASE WHEN EXISTS(SELECT 1 FROM event WHERE publisher_id IS NOT NULL)
 THEN (SELECT thumbnail_blob_id FROM event) ELSE (SELECT a.thumbnail_blob_id FROM mirror.project_attribute_history a
 WHERE a.project_id=$1 AND (($2::bigint IS NULL AND a.valid_to IS NULL) OR
 ($2 IS NOT NULL AND a.valid_from<=(SELECT observed_at FROM event)
 AND (a.valid_to IS NULL OR (SELECT observed_at FROM event)<a.valid_to)))
 ORDER BY a.valid_from DESC LIMIT 1) END AS id)
 SELECT p.project_id IS NOT NULL, $2::bigint IS NULL OR EXISTS(SELECT 1 FROM event),
 a.id IS NOT NULL, coalesce(p.repo_id,'scratch-'||p.project_id), r.sha256, b.byte_size,b.verification_status
 FROM attachment a LEFT JOIN mirror.projects p ON p.project_id=$1
 LEFT JOIN mirror.repository_objects r ON r.repo_id=coalesce(p.repo_id,'scratch-'||p.project_id) AND r.blob_id=a.id
 LEFT JOIN mirror.blobs b ON b.blob_id=r.blob_id`
	var project, event, attached bool
	var repo, sha, status *string
	var size *int64
	err := s.db.QueryRowContext(ctx, query, id, historyID).Scan(&project, &event, &attached, &repo, &sha, &size, &status)
	if err != nil {
		return FileReference{}, err
	}
	if !project {
		return FileReference{}, ErrProjectNotFound
	}
	if !event {
		return FileReference{}, ErrHistoryNotFound
	}
	if !attached {
		return FileReference{}, ErrThumbnailNotFound
	}
	if sha == nil {
		return FileReference{}, ErrArchivedObjectLost
	}
	return FileReference{RepoID: *repo, SHA256: *sha, ByteSize: *size, VerificationStatus: *status}, nil
}
