package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"strconv"

	"github.com/goplus/rescratch/api/catalog"
)

const CatalogPrefix = "/internal/v1/catalog/projects/"

func scratchRepo(id int64) string { return "scratch-" + strconv.FormatInt(id, 10) }

// One statement pins the head, the latest good version, and its complete asset inventory.
const projectStateSQL = `SELECT jsonb_build_object(
 'projectId',$1::bigint,'exists',p.project_id IS NOT NULL,'repoId',coalesce(p.repo_id,$2),'headCommitId',r.main_commit_id,
 'status',p.status,'lastObservedAt',p.last_observed_at,'currentVersion',
 CASE WHEN v.commit_id IS NOT NULL AND f.source IS NOT NULL THEN jsonb_build_object(
 'versionId',v.version_id,'commitId',v.commit_id,'upstreamModifiedAt',good.upstream_modified_at,
 'source',f.source||jsonb_build_object('format',v.format),'files',c.files,'complete',v.complete,'assets',
 COALESCE((SELECT jsonb_agg(jsonb_strip_nulls(jsonb_build_object('md5ext',va.md5ext,'status',va.status,
 'sha256',af.file->>'sha256','size',af.file->'size')) ORDER BY va.md5ext)
 FROM mirror.project_version_assets va LEFT JOIN LATERAL (SELECT file FROM jsonb_array_elements(c.files) file
 WHERE file->>'path'=va.md5ext) af ON true WHERE va.project_id=p.project_id AND va.version_id=v.version_id),'[]'::jsonb)) END,
 'thumbnail',thumb.obj,'thumbnailModifiedAt',thumb.modified,'rawMetadata',raw.obj)
 FROM (SELECT 1) seed LEFT JOIN mirror.projects p ON p.project_id=$1
 LEFT JOIN mirror.repositories r ON r.repo_id=coalesce(p.repo_id,$2)
 LEFT JOIN mirror.project_versions v ON v.project_id=p.project_id AND v.version_id=p.current_version_id
 LEFT JOIN mirror.repository_commits c ON (c.repo_id,c.commit_id)=(v.repo_id,v.commit_id)
 LEFT JOIN LATERAL (SELECT file AS source FROM jsonb_array_elements(c.files) file WHERE file->>'sha256'=v.version_id
 AND file->>'path' IN ('project.json','project.sb2','project.sb','project.bin') LIMIT 1) f ON true
 LEFT JOIN LATERAL (SELECT upstream_modified_at FROM mirror.observations WHERE project_id=p.project_id AND version_id=v.version_id AND result='ok'
 ORDER BY observed_at DESC, observation_id DESC LIMIT 1) good ON true
 LEFT JOIN LATERAL (SELECT jsonb_build_object('sha256',ro.sha256,'size',b.byte_size) obj,o.upstream_modified_at modified
 FROM mirror.observations o JOIN mirror.blobs b ON b.blob_id=o.thumbnail_blob_id JOIN mirror.repository_objects ro ON ro.blob_id=b.blob_id AND ro.repo_id=r.repo_id
 WHERE o.project_id=p.project_id AND b.verification_status='verified' AND o.result='ok' ORDER BY o.observed_at DESC,o.observation_id DESC LIMIT 1) thumb ON true
 LEFT JOIN LATERAL (SELECT jsonb_build_object('sha256',ro.sha256,'size',b.byte_size) obj FROM mirror.observations o JOIN mirror.blobs b ON b.blob_id=o.metadata_blob_id
 JOIN mirror.repository_objects ro ON ro.blob_id=b.blob_id AND ro.repo_id=r.repo_id WHERE o.project_id=p.project_id AND b.verification_status='verified'
 ORDER BY o.observed_at DESC,o.observation_id DESC LIMIT 1) raw ON true`

func (s *Snapshots) ProjectState(ctx context.Context, id int64) (catalog.State, error) {
	var state catalog.State
	var raw []byte
	err := s.db.QueryRowContext(ctx, projectStateSQL, id, scratchRepo(id)).Scan(&raw)
	if err == nil {
		err = json.Unmarshal(raw, &state)
		if err == nil && state.RepoID != scratchRepo(id) {
			return catalog.State{}, ErrInvalidArgument
		}
	}
	return state, err
}

func publicationReceipt(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, publisher, key string) (int64, string, catalog.Receipt, error) {
	var id int64
	var digest string
	var raw []byte
	var receipt catalog.Receipt
	err := q.QueryRowContext(ctx, `SELECT project_id,request_sha256,receipt_json FROM mirror.catalog_publication_operations WHERE publisher_id=$1 AND publication_id=$2`, publisher, key).Scan(&id, &digest, &raw)
	if err == nil {
		err = json.Unmarshal(raw, &receipt)
	}
	return id, digest, receipt, err
}
