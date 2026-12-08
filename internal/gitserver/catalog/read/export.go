package read

import (
	"context"

	pack "github.com/goplus/rescratch/internal/archive/export"
	"github.com/goplus/rescratch/internal/source/scratch"
)

const versionFirstMetadata = `SELECT rm.blob_id FROM mirror.raw_metadata_snapshots rm
 WHERE rm.project_id=v.project_id AND rm.observed_at<=v.first_seen_at
 AND NOT EXISTS (SELECT 1 FROM mirror.observations o WHERE rm.observed_at=v.first_seen_at
 AND o.project_id=v.project_id AND o.version_id=v.version_id AND o.result='ok'
 AND o.observed_at=v.first_seen_at AND o.observation_id<rm.source_observation_id)
 ORDER BY rm.observed_at DESC,rm.source_observation_id DESC LIMIT 1`

const exportSnapshotSQL = snapshotFields + `,
 'states',(SELECT jsonb_object_agg(f->>'sha256',coalesce(b.verification_status,'missing'))
 FROM jsonb_array_elements(tree.files) f LEFT JOIN mirror.repository_objects r ON r.repo_id=c.repo_id AND r.sha256=f->>'sha256'
 LEFT JOIN mirror.blobs b USING(blob_id)),
 'metadata',CASE WHEN meta.id IS NOT NULL THEN jsonb_build_object('repo',v.repo_id,'sha256',r.sha256,
 'byteSize',b.byte_size,'verificationStatus',b.verification_status) END)` + snapshotFrom + `
 LEFT JOIN LATERAL (SELECT CASE WHEN $3<>0 THEN coalesce(e.metadata_blob_id,(SELECT rm.blob_id FROM mirror.raw_metadata_snapshots rm
 WHERE rm.project_id=e.project_id AND rm.source_observation_id=e.observation_id)) ELSE (` + versionFirstMetadata + `) END AS id) meta ON true
 LEFT JOIN mirror.repository_objects r ON r.repo_id=v.repo_id AND r.blob_id=meta.id
 LEFT JOIN mirror.blobs b ON b.blob_id=r.blob_id)`

func (s *Reader) GetExportPlan(ctx context.Context, id int64, prefix string, historyID int64) (pack.Plan, error) {
	v, err := s.snapshot(ctx, id, prefix, historyID, true)
	if err != nil {
		return pack.Plan{}, err
	}
	if v.UnknownFiles {
		return pack.Plan{}, ErrHistorySnapshotUnavailable
	}
	if _, ok := v.Files[scratch.SourcePath(v.Format)]; !ok {
		return pack.Plan{}, ErrArchivedObjectLost
	}
	if v.Metadata != nil && v.Metadata.SHA256 == "" {
		return pack.Plan{}, ErrArchivedObjectLost
	}
	if len(v.Files)-1+len(v.Missing) != v.AssetCount {
		if historyID != 0 {
			return pack.Plan{}, ErrHistorySnapshotUnavailable
		}
		return pack.Plan{}, ErrStorageUnavailable
	}
	return v.export(id), nil
}

func (s *Reader) CheckExport(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, exportSnapshotSQL+" WHERE false", int64(0), "", int64(0))
	if err != nil {
		return err
	}
	return rows.Close()
}
