package query

import (
	"context"
)

// FileStatus rechecks the resolved object's verification state before a 304.
func (s *Reader) FileStatus(ctx context.Context, repoID, sha256 string) (string, error) {
	var status string
	err := s.db.QueryRowContext(ctx, `SELECT b.verification_status FROM mirror.repository_objects r
 JOIN mirror.blobs b USING(blob_id) WHERE r.repo_id=$1 AND r.sha256=$2`, repoID, sha256).Scan(&status)
	return status, err
}
