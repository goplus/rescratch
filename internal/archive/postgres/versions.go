package postgres

import (
	"context"

	api "github.com/goplus/rescratch/api/archive"
)

func (s Works) Version(ctx context.Context, id int64, version string) (api.WorkVersion, error) {
	v := api.WorkVersion{Version: version}
	err := s.DB.QueryRowContext(ctx, `SELECT format,archived_at FROM archive.project_versions
 WHERE project_id=$1 AND version=decode($2,'hex')`, id, version).Scan(&v.Format, &v.Uploaded)
	return v, err
}

// The digest is a stable cursor even while the current pointer changes.
func (s Works) Versions(ctx context.Context, id int64, marker string) (api.VersionPage, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT encode(version,'hex'),format,archived_at
 FROM archive.project_versions WHERE project_id=$1 AND version>decode($2,'hex')
 ORDER BY version LIMIT 101`, id, marker)
	if err != nil {
		return api.VersionPage{}, err
	}
	defer rows.Close()
	page := api.VersionPage{Versions: []api.WorkVersion{}}
	for rows.Next() {
		if len(page.Versions) == 100 {
			page.Marker = page.Versions[99].Version
			break
		}
		var v api.WorkVersion
		if err := rows.Scan(&v.Version, &v.Format, &v.Uploaded); err != nil {
			return api.VersionPage{}, err
		}
		page.Versions = append(page.Versions, v)
	}
	return page, rows.Err()
}
