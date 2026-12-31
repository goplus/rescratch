package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/lib/pq"
)

type Works struct{ DB *sql.DB }

const workFields = "project_id,title,author,coalesce(format,''),coalesce(encode(version,'hex'),''),modified_at,archived_at,revision,operation,missing_assets,on_demand"

func scanWork(row interface{ Scan(...any) error }) (w api.Work, err error) {
	var data []byte
	err = row.Scan(&w.ID, &w.Title, &w.Author, &w.Format, &w.Version, &w.Modified, &w.Archived, &w.Revision, &w.Operation, &data, &w.OnDemand)
	if err == nil {
		err = json.Unmarshal(data, &w.Missing)
	}
	return
}

func (s Works) Get(ctx context.Context, id int64) (api.Work, error) {
	return scanWork(s.DB.QueryRowContext(ctx, "SELECT "+workFields+" FROM archive.projects WHERE project_id=$1", id))
}

func (s Works) Ensure(ctx context.Context, id int64) (api.Work, error) {
	w, err := s.Get(ctx, id)
	if !errors.Is(err, sql.ErrNoRows) {
		return w, err
	}
	if _, err = s.DB.ExecContext(ctx, "INSERT INTO archive.projects(project_id) VALUES($1) ON CONFLICT DO NOTHING", id); err != nil {
		return w, err
	}
	return s.Get(ctx, id)
}

func (s Works) Batch(ctx context.Context, ids []int64) ([]api.Work, error) {
	rows, err := s.DB.QueryContext(ctx, "SELECT "+workFields+" FROM archive.projects WHERE project_id=ANY($1)", pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]api.Work, 0, len(ids))
	for rows.Next() {
		w, err := scanWork(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func (s Works) Save(ctx context.Context, id int64, in api.WorkCommit, missing map[string]string) (api.Work, error) {
	data, err := json.Marshal(missing)
	if err != nil {
		return api.Work{}, err
	}
	return scanWork(s.DB.QueryRowContext(ctx, `WITH eligible AS (
 SELECT project_id FROM archive.projects
 WHERE project_id=$1 AND revision=$7 AND (modified_at IS NULL OR modified_at <= $5)
 AND NOT EXISTS (SELECT 1 FROM archive.project_versions v
 WHERE v.project_id=$1 AND v.version=decode($2,'hex') AND v.format<>$11)
 FOR UPDATE
), added AS (
 INSERT INTO archive.project_versions(project_id,version,format,modified_at,archived_at)
 SELECT project_id,decode($2,'hex'),$11,$5,now() FROM eligible
 ON CONFLICT DO NOTHING RETURNING 1
)
UPDATE archive.projects SET
 format=$11,version=decode($2,'hex'),title=$3,author=$4,modified_at=$5,missing_assets=$6,
 archived_at=now(),revision=revision+1,operation=$8,source_size=$9,version_count=version_count+(SELECT count(*) FROM added),
 on_demand=CASE WHEN version=decode($2,'hex') THEN on_demand ELSE $12 END,
 asset_count=CASE WHEN version=decode($2,'hex') THEN asset_count ELSE $10 END
 WHERE project_id IN (SELECT project_id FROM eligible)
 RETURNING `+workFields, id, in.Version, in.Title, in.Author, in.Modified, string(data), in.Revision, in.Operation, in.Size, len(in.Assets), in.Format, in.OnDemand))
}

func (s Works) Repaired(ctx context.Context, id int64, version, name string) (api.Work, error) {
	return scanWork(s.DB.QueryRowContext(ctx, `UPDATE archive.projects SET missing_assets=missing_assets - $3::text, revision=revision+1
 WHERE project_id=$1 AND version=decode($2,'hex') AND missing_assets ? $3 RETURNING `+workFields, id, version, name))
}
