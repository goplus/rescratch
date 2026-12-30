package postgres

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/lib/pq"
)

// The direct namespace is private to the backend. Only verified bytes can
// enter the existing repository object index.
type directBackend interface {
	DirectEnabled() bool
	Grant(context.Context, string, int64, time.Time) (api.UploadGrant, error)
	VerifyDirect(context.Context, string, api.UploadIntent) error
	Discard(context.Context, []string) error
}

func directKey(id string) string { return "direct/" + id }

func (s *Objects) PrepareUpload(ctx context.Context, caller, repo string, in api.UploadIntent) (api.UploadGrant, error) {
	var empty api.UploadGrant
	b, ok := s.backend.(directBackend)
	if !ok || !b.DirectEnabled() {
		return api.UploadGrant{State: "proxy"}, nil
	}
	if len(in.Member) == 0 || len(in.Member) > 512 || in.Size <= 0 || in.Size > 64<<20 || !sha256Pattern.MatchString(in.SHA256) ||
		!(in.Kind == "asset" && archive.ValidMD5(in.MD5) || in.Kind == "source" && in.MD5 == "") {
		return empty, ErrInvalidArgument
	}
	if _, err := s.snapshots.MainHead(ctx, repo); err != nil {
		return empty, err
	}
	if _, err := s.VerifiedObjectID(ctx, nil, repo, in.SHA256, in.Size, in.MD5); err == nil {
		// Check the physical object as well. Missing bytes must use the repair path.
		obj, err := s.Check(ctx, repo, []ObjectQuery{{Algorithm: archivebase.HashAlgorithmSHA256, Digest: in.SHA256}}, nil)
		if err != nil {
			return empty, err
		}
		if len(obj.Available) > 0 {
			return api.UploadGrant{State: "ready"}, nil
		}
		return api.UploadGrant{State: "proxy"}, nil
	} else if !errors.Is(err, ErrObjectRequired) {
		return empty, err
	}

	// Existing broken objects need the verified overwrite path, never a direct overwrite.
	var repair bool
	if err := s.snapshots.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM mirror.blobs WHERE blob_kind='repository' AND hash_algorithm='sha256' AND content_hash=$1 AND verification_status IN ('bad_hash','missing','pending'))`, in.SHA256).Scan(&repair); err != nil {
		return empty, err
	}
	if repair {
		return api.UploadGrant{State: "proxy"}, nil
	}
	// Stable content identity survives a new batch/member key on another node.
	candidate := uuid.NewString()
	var id string
	var expires time.Time
	err := s.snapshots.db.QueryRowContext(ctx, `INSERT INTO mirror.direct_uploads
 (upload_id,caller,repo_id,kind,sha256,md5,byte_size,expires_at)
 VALUES ($1,$2,$3,$4,$5,$6,$7,now()+interval '15 minutes')
 ON CONFLICT(caller,repo_id,kind,sha256,md5,byte_size) WHERE NOT retired DO UPDATE SET
 expires_at=excluded.expires_at
 RETURNING upload_id,expires_at`, candidate, caller, repo, in.Kind, in.SHA256, in.MD5, in.Size).Scan(&id, &expires)
	if err != nil {
		return empty, err
	}
	if id != candidate {
		// Lost acknowledgement: attempt confirmation before issuing another ticket.
		result, err := s.CompleteUpload(ctx, caller, repo, id)
		if !errors.Is(err, fs.ErrNotExist) {
			return result, err
		}
	}
	grant, err := b.Grant(ctx, directKey(id), in.Size, expires)
	if err != nil {
		return empty, err
	}
	grant.ID = id
	grant.State = "upload"
	return grant, nil
}

func (s *Objects) CompleteUpload(ctx context.Context, caller, repo, id string) (api.UploadGrant, error) {
	var empty api.UploadGrant
	ready := api.UploadGrant{ID: id, State: "ready"}
	b, ok := s.backend.(directBackend)
	if !ok || !b.DirectEnabled() {
		return empty, ErrUnavailable
	}
	parsed, err := uuid.Parse(id)
	if err != nil || parsed.String() != id {
		return empty, ErrInvalidArgument
	}
	select {
	case s.directSlots <- struct{}{}:
		defer func() { <-s.directSlots }()
	case <-ctx.Done():
		return empty, ctx.Err()
	}
	var in api.UploadIntent
	var completed bool
	err = s.snapshots.db.QueryRowContext(ctx, `SELECT kind,sha256,md5,byte_size,completed_at IS NOT NULL
 FROM mirror.direct_uploads WHERE upload_id=$1 AND caller=$2 AND repo_id=$3 AND NOT retired`, id, caller, repo).Scan(&in.Kind, &in.SHA256, &in.MD5, &in.Size, &completed)
	if errors.Is(err, sql.ErrNoRows) {
		return empty, ErrInvalidArgument
	}
	if err != nil {
		return empty, err
	}
	if completed {
		if _, err = s.VerifiedObjectID(ctx, nil, repo, in.SHA256, in.Size, in.MD5); err != nil {
			return empty, err
		}
		return ready, nil
	}
	// No transaction spans the network. Never reserve a global digest using
	// unverified client metadata (a wrong size would poison future reservations).
	if err = b.VerifyDirect(ctx, directKey(id), in); err != nil {
		if errors.Is(err, archive.ErrHashMismatch) {
			// A write-once key with incorrect bytes cannot be retried in place.
			if _, e := s.snapshots.db.ExecContext(ctx, `UPDATE mirror.direct_uploads SET retired=true WHERE upload_id=$1 AND completed_at IS NULL`, id); e != nil {
				return empty, e
			}
		}
		if errors.Is(err, fs.ErrNotExist) {
			if _, e := s.VerifiedObjectID(ctx, nil, repo, in.SHA256, in.Size, in.MD5); e == nil {
				return ready, nil
			}
		}
		return empty, err
	}
	r := &objectWrite{ctx: ctx, repo: repo, sha: in.SHA256, md5: in.MD5, size: in.Size, uploadID: id, key: directKey(id)}
	err = s.directWrites.submit(r, s.snapshots.db, adoptUploads)
	var existing *existingKey
	if errors.As(err, &existing) {
		// The first transaction rolled back. Check storage without holding locks.
		r.checkedKey = existing.key
		err = s.backend.Check(ctx, r.checkedKey, r.size)
		if errors.Is(err, fs.ErrNotExist) {
			r.replaceMissing = true
		} else if err != nil {
			return empty, err
		}
		err = s.directWrites.submit(r, s.snapshots.db, adoptUploads)
	}
	if err != nil {
		return empty, err
	}
	return ready, nil
}

// Split a mixed batch so only the conflicting upload needs a storage check.
type existingKey struct {
	key string
}

func (*existingKey) Error() string { return "existing object needs a storage check" }
func (*existingKey) Unwrap() error { return errObjectConflict }

// Bind the verified key, register the reference and close the ticket atomically.
// Keep a live winner's key. No network I/O under row locks.
func adoptUploads(ctx context.Context, tx *sql.Tx, items []*objectWrite) error {
	var ids, shas, keys []string
	var sizes []int64
	for _, r := range items {
		ids = append(ids, r.uploadID)
		shas = append(shas, r.sha)
		keys = append(keys, r.key)
		sizes = append(sizes, r.size)
	}
	var active int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM (
 SELECT u.upload_id FROM mirror.direct_uploads u JOIN unnest($1::uuid[]) i(id) ON i.id=u.upload_id
 WHERE NOT retired ORDER BY u.upload_id FOR UPDATE OF u) locked`, pq.Array(ids)).Scan(&active); err != nil {
		return err
	}
	if active != len(items) {
		return errObjectConflict
	}
	if _, err := tx.ExecContext(ctx, `SELECT repo_id FROM mirror.repositories WHERE repo_id=$1 FOR KEY SHARE`, items[0].repo); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO mirror.blobs(blob_kind,hash_algorithm,content_hash,object_key,byte_size,storage_sha256,verification_status,first_seen_at,last_seen_at)
 SELECT 'repository','sha256',sha,k,sz,sha,'verified',now(),now()
 FROM unnest($1::text[],$2::text[],$3::bigint[]) i(sha,k,sz)
 ORDER BY sha,k ON CONFLICT(blob_kind,hash_algorithm,content_hash) DO NOTHING`, pq.Array(shas), pq.Array(keys), pq.Array(sizes))
	if err != nil {
		return err
	}
	// A concurrent legacy PUT may have reserved a pending blob. Never promote
	// unverified bytes at that key. Its writer must finish first.
	rows, err := tx.QueryContext(ctx, `SELECT i.n,b.blob_id,b.object_key FROM unnest($1::text[],$2::bigint[]) WITH ORDINALITY i(sha,sz,n)
 JOIN mirror.blobs b ON b.blob_kind='repository' AND b.hash_algorithm='sha256' AND b.content_hash=i.sha
 WHERE b.byte_size=i.sz AND b.storage_encoding='identity' AND b.verification_status='verified'
 ORDER BY b.blob_id FOR UPDATE OF b`, pq.Array(shas), pq.Array(sizes))
	if err != nil {
		return err
	}
	var repairs []*objectWrite
	n := 0
	for rows.Next() {
		var index int
		var id int64
		var key string
		if err = rows.Scan(&index, &id, &key); err != nil {
			rows.Close()
			return err
		}
		r := items[index-1]
		r.id = id
		if key != r.key {
			if key != r.checkedKey {
				rows.Close()
				return &existingKey{key}
			}
			if r.replaceMissing {
				repairs = append(repairs, r)
			}
		}
		n++
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	if n != len(items) {
		return errObjectConflict
	}
	// The locked row still points to the missing key. Preserve its blob ID
	// so every repository sees the verified replacement at commit.
	for _, r := range repairs {
		if _, err = tx.ExecContext(ctx, `UPDATE mirror.blobs SET object_key=$1 WHERE blob_id=$2 AND object_key=$3`, r.key, r.id, r.checkedKey); err != nil {
			return err
		}
	}
	if err = publishObjects(ctx, tx, items); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE mirror.direct_uploads SET completed_at=now()
 WHERE upload_id=ANY($1::uuid[]) AND completed_at IS NULL`, pq.Array(ids))
	return err
}

// Keep staged bytes immutable until all credentials expire. Expired unfinished
// uploads keep a recovery window before garbage collection.
func (s *Objects) CleanUploads(ctx context.Context) error {
	b, ok := s.backend.(directBackend)
	if !ok || !b.DirectEnabled() {
		return nil
	}
	for ctx.Err() == nil {
		// Retire before deletion so concurrent Prepare can never renew a key being removed.
		rows, err := s.snapshots.db.QueryContext(ctx, `UPDATE mirror.direct_uploads SET retired=true WHERE upload_id IN (
 SELECT upload_id FROM mirror.direct_uploads WHERE expires_at<now() AND
 (retired OR completed_at IS NOT NULL OR expires_at<now()-interval '1 day')
 ORDER BY expires_at LIMIT 256 FOR UPDATE SKIP LOCKED) RETURNING upload_id`)
		if err != nil {
			return err
		}
		var ids, keys []string
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
			keys = append(keys, directKey(id))
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		// The statement after retirement sees every adoption that committed before
		// the row lock was acquired. A retired ticket can no longer be adopted.
		orphaned, err := s.snapshots.db.QueryContext(ctx, `SELECT k FROM unnest($1::text[]) AS t(k)
 WHERE NOT EXISTS (SELECT FROM mirror.blobs WHERE object_key=k)`, pq.Array(keys))
		if err != nil {
			return err
		}
		var unused []string
		for orphaned.Next() {
			var key string
			if err = orphaned.Scan(&key); err != nil {
				orphaned.Close()
				return err
			}
			unused = append(unused, key)
		}
		orphaned.Close()
		if err = orphaned.Err(); err != nil {
			return err
		}
		if len(unused) > 0 {
			if err = b.Discard(ctx, unused); err != nil {
				return err
			}
		}
		if _, err = s.snapshots.db.ExecContext(ctx, `DELETE FROM mirror.direct_uploads WHERE retired AND upload_id=ANY($1::uuid[])`, pq.Array(ids)); err != nil {
			return err
		}
		if len(ids) < 256 {
			return nil
		}
	}
	return ctx.Err()
}
