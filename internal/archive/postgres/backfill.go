package postgres

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"

	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/source/scratch"
)

// BackfillStats counts newly created commits and mappings, and unavailable files encountered.
type BackfillStats struct{ Commits, Mappings, Lost, BadHash int }

// Include history-only attachments even when the project has no successful version.
const attachmentRefs = `
SELECT project_id,thumbnail_blob_id AS id FROM mirror.observations WHERE thumbnail_blob_id IS NOT NULL
UNION SELECT project_id,metadata_blob_id FROM mirror.observations WHERE metadata_blob_id IS NOT NULL
UNION SELECT project_id,thumbnail_blob_id FROM mirror.project_attribute_history WHERE thumbnail_blob_id IS NOT NULL
UNION SELECT project_id,blob_id FROM mirror.raw_metadata_snapshots`

// Backfill processes one project per transaction. A dry run exercises the same constraints,
// reads the same bytes and rolls back every project. Neither mode writes object storage.
func (s *Objects) Backfill(ctx context.Context, dryRun bool) (BackfillStats, error) {
	var stats BackfillStats
	rows, err := s.snapshots.db.QueryContext(ctx, `
SELECT DISTINCT project_id FROM (
 SELECT v.project_id FROM mirror.project_versions v
 LEFT JOIN mirror.repository_commits c USING (repo_id,commit_id)
 WHERE v.commit_id IS NULL OR c.operation_id LIKE 'legacy-backfill:%'
 UNION ALL SELECT va.project_id FROM mirror.project_version_assets va JOIN mirror.assets a USING(md5ext)
 JOIN mirror.blobs b USING(blob_id) WHERE a.content_sha256 IS NULL AND b.hash_algorithm='md5'
 UNION ALL SELECT a.project_id FROM (`+attachmentRefs+`) a JOIN mirror.projects p USING(project_id)
 WHERE NOT EXISTS(SELECT 1 FROM mirror.repository_objects r WHERE r.repo_id=coalesce(p.repo_id,'scratch-'||p.project_id) AND r.blob_id=a.id)
) candidates ORDER BY project_id`)
	if err != nil {
		return stats, err
	}
	ids, err := scanIDs(rows)
	if err != nil {
		return stats, err
	}
	for _, id := range ids {
		delta, err := s.backfillProject(ctx, id, dryRun)
		if err != nil {
			return stats, fmt.Errorf("project %d: %w", id, err)
		}
		stats.Commits += delta.Commits
		stats.Mappings += delta.Mappings
		stats.Lost += delta.Lost
		stats.BadHash += delta.BadHash
	}
	return stats, nil
}

func scanIDs(rows *sql.Rows) ([]int64, error) {
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

type legacyVersion struct {
	version, format string
	source, size    int64
	assetCount      int
	reason          *string
}
type backfillProject struct {
	tx       *sql.Tx
	objects  *Objects
	id       int64
	repo     string
	verified map[int64]verifiedObject
	stats    BackfillStats
}

func (s *Objects) backfillProject(ctx context.Context, id int64, dryRun bool) (BackfillStats, error) {
	p := backfillProject{id: id, objects: s, verified: make(map[int64]verifiedObject)}
	tx, err := s.snapshots.db.BeginTx(ctx, nil)
	if err != nil {
		return p.stats, err
	}
	defer tx.Rollback()
	p.tx = tx
	err = tx.QueryRowContext(ctx, `SELECT coalesce(repo_id,$2) FROM mirror.projects WHERE project_id=$1 FOR UPDATE`, id, archive.ProjectRepoID(id)).Scan(&p.repo)
	if err != nil {
		return p.stats, err
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO mirror.repositories(repo_id) VALUES($1) ON CONFLICT DO NOTHING`, p.repo); err != nil {
		return p.stats, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE mirror.projects SET repo_id=$2 WHERE project_id=$1 AND repo_id IS NULL`, id, p.repo); err != nil {
		return p.stats, err
	}
	// Prefer the current version for a repository without a head, then the most recent version.
	rows, err := tx.QueryContext(ctx, `SELECT v.version_id,v.format,v.project_blob_id,v.byte_size,v.asset_count,v.incomplete_reason
FROM mirror.project_versions v JOIN mirror.projects p USING(project_id)
LEFT JOIN mirror.repository_commits c ON (c.repo_id,c.commit_id)=(v.repo_id,v.commit_id)
WHERE v.project_id=$1 AND (v.commit_id IS NULL OR c.operation_id LIKE 'legacy-backfill:%')
ORDER BY (v.version_id=p.current_version_id) DESC NULLS LAST,v.first_seen_at DESC,v.version_id`, id)
	if err != nil {
		return p.stats, err
	}
	var versions []legacyVersion
	for rows.Next() {
		var v legacyVersion
		if err = rows.Scan(&v.version, &v.format, &v.source, &v.size, &v.assetCount, &v.reason); err != nil {
			rows.Close()
			return p.stats, err
		}
		versions = append(versions, v)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return p.stats, err
	}
	for _, v := range versions {
		if err = p.version(ctx, v); err != nil {
			return p.stats, fmt.Errorf("version %s: %w", v.version, err)
		}
	}
	// A shared MD5 asset may only occur in a version already published by Sync.
	// Fill its object identity without replacing that version's immutable commit.
	rows, err = tx.QueryContext(ctx, `SELECT DISTINCT a.md5ext,a.status,a.blob_id,a.content_sha256 FROM mirror.project_version_assets va
 JOIN mirror.assets a USING(md5ext) JOIN mirror.blobs b USING(blob_id)
 JOIN mirror.project_versions v USING(project_id,version_id)
 JOIN mirror.repository_commits c ON (c.repo_id,c.commit_id)=(v.repo_id,v.commit_id)
 WHERE va.project_id=$1 AND a.content_sha256 IS NULL AND b.hash_algorithm='md5' AND c.operation_id NOT LIKE 'legacy-backfill:%'
 ORDER BY a.md5ext`, id)
	if err != nil {
		return p.stats, err
	}
	assets, err := scanLegacyAssets(rows)
	if err != nil {
		return p.stats, err
	}
	for _, a := range assets {
		o, err := p.registerAsset(ctx, a)
		if err != nil {
			return p.stats, err
		}
		p.countStatus(o.status)
	}
	rows, err = tx.QueryContext(ctx, `SELECT id FROM (`+attachmentRefs+`) a WHERE project_id=$1 AND NOT EXISTS
 (SELECT 1 FROM mirror.repository_objects WHERE repo_id=$2 AND blob_id=a.id) ORDER BY id`, id, p.repo)
	if err != nil {
		return p.stats, err
	}
	ids, err := scanIDs(rows)
	if err != nil {
		return p.stats, err
	}
	for _, ref := range ids {
		obj, err := p.register(ctx, ref, "", "")
		if err != nil {
			return p.stats, err
		}
		if obj.status != "ok" {
			p.countStatus(obj.status)
			continue // The migration guard requires this attachment to be restored.
		}
		if ref != obj.id {
			if err = p.relinkAttachment(ctx, ref, obj.id); err != nil {
				return p.stats, err
			}
		}
	}
	if dryRun {
		return p.stats, tx.Rollback()
	}
	return p.stats, tx.Commit()
}

func (p *backfillProject) relinkAttachment(ctx context.Context, oldID, newID int64) error {
	// Identical bytes can have separate old rows for different uses, but a repository
	// admits one mapping per SHA-256. Point the project's attachment at that verified copy.
	for _, q := range []string{
		`UPDATE mirror.observations SET thumbnail_blob_id=$3 WHERE project_id=$1 AND thumbnail_blob_id=$2`,
		`UPDATE mirror.observations SET metadata_blob_id=$3 WHERE project_id=$1 AND metadata_blob_id=$2`,
		`UPDATE mirror.project_attribute_history SET thumbnail_blob_id=$3 WHERE project_id=$1 AND thumbnail_blob_id=$2`,
		`UPDATE mirror.raw_metadata_snapshots SET blob_id=$3 WHERE project_id=$1 AND blob_id=$2`,
	} {
		if _, err := p.tx.ExecContext(ctx, q, p.id, oldID, newID); err != nil {
			return err
		}
	}
	return nil
}

type legacyObject struct {
	id, size    int64
	sha, status string
}

func (p *backfillProject) register(ctx context.Context, id int64, wantSHA, wantMD5 string) (legacyObject, error) {
	obj := legacyObject{id: id, status: "ok"}
	var key, algo, digest, encoding string
	var recorded *string
	err := p.tx.QueryRowContext(ctx, `SELECT object_key,byte_size,hash_algorithm,content_hash,storage_encoding,storage_sha256
FROM mirror.blobs WHERE blob_id=$1 FOR UPDATE`, id).Scan(&key, &obj.size, &algo, &digest, &encoding, &recorded)
	if err != nil {
		return obj, err
	}
	if encoding != "identity" {
		return obj, fmt.Errorf("object %d uses unsupported storage encoding %q", id, encoding)
	}
	sha, md, err := p.hashObject(ctx, id, key, obj.size)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		obj.status = "lost"
	case errors.Is(err, errObjectSize):
		obj.status = "bad_hash"
	case err != nil:
		return obj, err
	case (algo == "sha256" && digest != sha) || (algo == "md5" && digest != md) || (recorded != nil && *recorded != sha):
		obj.status = "bad_hash"
	}
	if obj.status != "ok" {
		state := "bad_hash"
		if obj.status == "lost" {
			state = "missing"
		}
		_, err = p.tx.ExecContext(ctx, `UPDATE mirror.blobs SET verification_status=$2 WHERE blob_id=$1 AND verification_status<>$2`, id, state)
		return obj, err
	}
	// A mismatched reference does not invalidate a different, correctly indexed object.
	if (wantSHA != "" && sha != wantSHA) || (wantMD5 != "" && md != wantMD5) {
		obj.status = "bad_hash"
		return obj, nil
	}
	obj.sha = sha
	_, err = p.tx.ExecContext(ctx, `UPDATE mirror.blobs SET storage_sha256=$2,verification_status='verified',
 last_verified_at=greatest(clock_timestamp(),last_verified_at+interval '1 microsecond')
 WHERE blob_id=$1 AND (storage_sha256 IS DISTINCT FROM $2 OR verification_status<>'verified' OR last_verified_at IS NULL)`, id, sha)
	if err != nil {
		return obj, err
	}
	res, err := p.tx.ExecContext(ctx, `INSERT INTO mirror.repository_objects(repo_id,sha256,blob_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, p.repo, sha, id)
	if err != nil {
		return obj, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return obj, err
	}
	if n == 1 {
		p.stats.Mappings++
	} else {
		var mapped int64
		var otherKey, encoding, status string
		var size int64
		err = p.tx.QueryRowContext(ctx, `SELECT b.blob_id,object_key,byte_size,storage_encoding,verification_status
 FROM mirror.repository_objects r JOIN mirror.blobs b USING(blob_id) WHERE repo_id=$1 AND sha256=$2 FOR UPDATE OF r,b`, p.repo, sha).Scan(&mapped, &otherKey, &size, &encoding, &status)
		if err != nil {
			return obj, err
		}
		if mapped != id {
			if encoding != "identity" {
				return obj, fmt.Errorf("object %d uses unsupported storage encoding %q", mapped, encoding)
			}
			other, _, readErr := p.hashObject(ctx, mapped, otherKey, size)
			switch {
			case errors.Is(readErr, fs.ErrNotExist):
				status = "missing"
			case errors.Is(readErr, errObjectSize):
				status = "bad_hash"
			case readErr != nil:
				return obj, readErr
			case other != sha || size != obj.size:
				status = "bad_hash"
			default:
				if status == "verified" {
					obj.id = mapped
				}
			}
			if obj.id == id {
				if _, err = p.tx.ExecContext(ctx, `UPDATE mirror.blobs SET verification_status=$2 WHERE blob_id=$1`, mapped, status); err != nil {
					return obj, err
				}
				if _, err = p.tx.ExecContext(ctx, `UPDATE mirror.repository_objects SET blob_id=$3 WHERE repo_id=$1 AND sha256=$2`, p.repo, sha, id); err != nil {
					return obj, err
				}
				if err = p.relinkAttachment(ctx, mapped, id); err != nil {
					return obj, err
				}
				// Preserve MD5 lookup when the canonical copy changes.
				wantMD5 = md
				p.stats.Mappings++
			}
		}
	}
	if wantMD5 != "" {
		_, err = p.tx.ExecContext(ctx, `INSERT INTO mirror.blob_digests(blob_id,algorithm,digest,verified_at)
 VALUES($1,'md5',$2,now()) ON CONFLICT (blob_id,algorithm) DO UPDATE
 SET digest=excluded.digest,verified_at=excluded.verified_at WHERE mirror.blob_digests.digest<>excluded.digest`, obj.id, md)
	}
	return obj, err
}

// Successful reads are reusable while the project transaction holds the blob row lock.
type verifiedObject struct{ sha, md5 string }

func (p *backfillProject) hashObject(ctx context.Context, id int64, key string, size int64) (string, string, error) {
	if v, ok := p.verified[id]; ok {
		return v.sha, v.md5, ctx.Err()
	}
	body, err := p.objects.backend.Open(ctx, key, size)
	if err != nil {
		return "", "", err
	}
	defer body.Close()
	sha, md := sha256.New(), md5.New()
	n, err := io.Copy(io.MultiWriter(sha, md), body)
	if err != nil {
		return "", "", err
	}
	if n != size {
		return "", "", errObjectSize
	}
	v := verifiedObject{hex.EncodeToString(sha.Sum(nil)), hex.EncodeToString(md.Sum(nil))}
	p.verified[id] = v
	return v.sha, v.md5, ctx.Err()
}

func (p *backfillProject) version(ctx context.Context, v legacyVersion) error {
	files := []archive.RepositoryFile{}
	source, err := p.register(ctx, v.source, v.version, "")
	if err != nil {
		return err
	}
	if source.size != v.size && source.status == "ok" {
		source.status = "bad_hash"
	}
	p.countStatus(source.status)
	if source.status == "ok" {
		files = append(files, archive.RepositoryFile{Path: scratch.SourcePath(v.format), SHA256: source.sha, Size: source.size})
	}
	rows, err := p.tx.QueryContext(ctx, `SELECT va.md5ext,va.status,a.blob_id,a.content_sha256 FROM mirror.project_version_assets va
 JOIN mirror.assets a USING(md5ext) WHERE va.project_id=$1 AND va.version_id=$2 ORDER BY va.md5ext`, p.id, v.version)
	if err != nil {
		return err
	}
	assets, err := scanLegacyAssets(rows)
	if err != nil {
		return err
	}
	missing := 0
	for _, a := range assets {
		if a.id == nil && a.status == "missing" {
			missing++
			continue
		}
		obj, err := p.registerAsset(ctx, a)
		if err != nil {
			return err
		}
		p.countStatus(obj.status)
		// A global copy can become available after this version recorded a missing file.
		if a.status == "missing" {
			missing++
			continue
		}
		if a.status != obj.status {
			if _, err = p.tx.ExecContext(ctx, `UPDATE mirror.project_version_assets SET status=$4 WHERE project_id=$1 AND version_id=$2 AND md5ext=$3`, p.id, v.version, a.name, obj.status); err != nil {
				return err
			}
		}
		if obj.status == "ok" {
			files = append(files, archive.RepositoryFile{Path: a.name, SHA256: obj.sha, Size: obj.size})
		} else {
			missing++
		}
	}
	key := "legacy-backfill:" + v.version
	// A later audit may find loss or repair. Keep the original operation and commit immutable.
	_, digest, err := canonicalManifest(files)
	if err != nil {
		return err
	}
	var previous string
	err = p.tx.QueryRowContext(ctx, `SELECT tree_digest FROM mirror.repository_commits WHERE repo_id=$1 AND operation_id=$2`, p.repo, key).Scan(&previous)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if previous != "" && previous != digest {
		key += ":" + digest
	}
	receipt, created, err := commitInTransaction(ctx, p.tx, p.repo, key, SnapshotRequest{Mode: archive.CommitModeDetached, Files: files})
	if err != nil {
		return err
	}
	if created {
		p.stats.Commits++
	}
	complete := len(assets) == v.assetCount && missing == 0 && source.status == "ok"
	reason := v.reason
	if source.status != "ok" {
		// There is no per-version asset row on which to record source loss.
		reason = &source.status
	} else if complete || (reason != nil && (*reason == "lost" || *reason == "bad_hash")) {
		reason = nil
	}
	_, err = p.tx.ExecContext(ctx, `UPDATE mirror.project_versions SET repo_id=$3,commit_id=$4,missing_asset_count=$5,complete=$6,incomplete_reason=$7
WHERE project_id=$1 AND version_id=$2 AND (repo_id,commit_id,missing_asset_count,complete,incomplete_reason)
 IS DISTINCT FROM ($3::text,$4::text,$5::int,$6::boolean,$7::text)`, p.id, v.version, p.repo, receipt.CommitID, missing, complete, reason)
	if err != nil {
		return err
	}
	_, err = p.tx.ExecContext(ctx, `UPDATE mirror.repositories SET main_commit_id=$2 WHERE repo_id=$1 AND main_commit_id IS NULL`, p.repo, receipt.CommitID)
	return err
}

type legacyAsset struct {
	name, status string
	id           *int64
	sha          *string
}

func scanLegacyAssets(rows *sql.Rows) ([]legacyAsset, error) {
	defer rows.Close()
	var assets []legacyAsset
	for rows.Next() {
		var a legacyAsset
		if err := rows.Scan(&a.name, &a.status, &a.id, &a.sha); err != nil {
			return nil, err
		}
		assets = append(assets, a)
	}
	return assets, rows.Err()
}

func (p *backfillProject) registerAsset(ctx context.Context, a legacyAsset) (legacyObject, error) {
	obj := legacyObject{status: "lost"}
	if a.id != nil {
		var expected string
		if a.sha != nil {
			expected = *a.sha
		}
		var err error
		if !scratch.ValidMD5Ext(a.name) {
			return obj, fmt.Errorf("invalid legacy asset name %q", a.name)
		}
		obj, err = p.register(ctx, *a.id, expected, a.name[:32])
		if err != nil {
			return obj, err
		}
	}
	state := obj.status
	if state == "ok" {
		state = "verified"
	}
	_, err := p.tx.ExecContext(ctx, `UPDATE mirror.assets SET status=$2,content_sha256=coalesce(nullif($3,''),content_sha256)
 WHERE md5ext=$1 AND (status<>$2 OR ($3<>'' AND content_sha256 IS DISTINCT FROM $3))`, a.name, state, obj.sha)
	return obj, err
}

func (p *backfillProject) countStatus(status string) {
	switch status {
	case "lost":
		p.stats.Lost++
	case "bad_hash":
		p.stats.BadHash++
	}
}
