package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lib/pq"
)

type objectWrite struct {
	uploadID, checkedKey      string
	replaceMissing            bool
	ctx                       context.Context
	repo, sha, kind, key, md5 string
	size, id                  int64
	verified, created         bool
	done                      chan error
}

const objectWorkers = 4

type objectShard struct {
	repo string
	lane byte
}

// 每仓库按摘要分两路，同一对象始终串行。一个仓库最多占用一半执行位。
func (r *objectWrite) shard() objectShard {
	key := objectShard{repo: r.repo}
	if r.sha != "" {
		key.lane = r.sha[0] & 1
	}
	return key
}

type objectQueue struct {
	mu      sync.Mutex
	running map[objectShard]bool
	pending []*objectWrite
}

type objectStatement func(context.Context, *sql.Tx, []*objectWrite) error

func (q *objectQueue) submit(r *objectWrite, db *sql.DB, write objectStatement) error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	r.done = make(chan error, 1)
	q.mu.Lock()
	if q.running == nil {
		q.running = make(map[objectShard]bool)
	}
	key := r.shard()
	if len(q.running) < objectWorkers && !q.running[key] {
		q.running[key] = true
		go q.run(key, []*objectWrite{r}, db, write)
	} else {
		q.pending = append(q.pending, r)
	}
	q.mu.Unlock()
	select {
	case err := <-r.done:
		return err
	case <-r.ctx.Done():
		// 已被取走的请求要等事务结束，避免在提交期间误报取消。
		q.mu.Lock()
		for i, p := range q.pending {
			if p == r {
				q.pending = slices.Delete(q.pending, i, i+1)
				q.mu.Unlock()
				return r.ctx.Err()
			}
		}
		q.mu.Unlock()
		return <-r.done
	}
}

func (q *objectQueue) run(key objectShard, batch []*objectWrite, db *sql.DB, write objectStatement) {
	for len(batch) > 0 {
		executeObjects(db, write, batch)
		key, batch = q.next(key)
	}
}

// 先选最早可执行的分片，只合并该分片的请求。没有常驻协程或定时窗口。
func (q *objectQueue) next(previous objectShard) (key objectShard, batch []*objectWrite) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.running, previous)
	q.pending = slices.DeleteFunc(q.pending, func(r *objectWrite) bool {
		if len(batch) == 0 {
			key = r.shard()
			if q.running[key] {
				return false
			}
			q.running[key] = true
		}
		if len(batch) == 64 || r.shard() != key {
			return false
		}
		batch = append(batch, r)
		return true
	})
	return key, batch
}

var errObjectConflict = fmt.Errorf("object mapping conflict: %w", ErrUnavailable)

func splittableObjectError(err error) bool {
	if errors.Is(err, ErrHashMismatch) || errors.Is(err, errObjectConflict) || errors.Is(err, sql.ErrNoRows) {
		return true
	}
	var pg *pq.Error
	return errors.As(err, &pg) && (pg.Code.Class() == "22" || pg.Code.Class() == "23")
}

func executeObjects(db *sql.DB, write objectStatement, batch []*objectWrite) {
	active := batch[:0]
	for _, r := range batch {
		if err := r.ctx.Err(); err != nil {
			r.done <- err
			continue
		}
		active = append(active, r)
	}
	if len(active) == 0 {
		return
	}
	err, split := objectTransaction(db, write, active)
	if split && len(active) > 1 {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			// 已回滚，过滤取消项后其余请求仍合为一批。
			executeObjects(db, write, active)
			return
		}
		mid := len(active) / 2
		executeObjects(db, write, active[:mid])
		executeObjects(db, write, active[mid:])
		return
	}
	for _, r := range active {
		r.done <- err
	}
}

func objectTransaction(db *sql.DB, write objectStatement, batch []*objectWrite) (error, bool) {
	ctx := batch[0].ctx
	if len(batch) > 1 {
		// 单个取消不能中断其他请求的 SQL。全部取消时仍能打断锁等待。
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Minute)
		defer cancel()
		var remaining atomic.Int32
		remaining.Store(int32(len(batch)))
		for _, r := range batch {
			stop := context.AfterFunc(r.ctx, func() {
				if remaining.Add(-1) == 0 {
					cancel()
				}
			})
			defer stop()
		}
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err, false
	}
	if err = write(ctx, tx, batch); err != nil {
		_ = tx.Rollback()
		if ctx.Err() != nil {
			return ctx.Err(), false
		}
		return err, splittableObjectError(err)
	}
	for _, r := range batch {
		if err := r.ctx.Err(); err != nil {
			_ = tx.Rollback()
			return err, true
		}
	}
	// COMMIT 结果可能未知，任何错误均原样返回，不重放。
	return tx.Commit(), false
}

func reserveObjects(ctx context.Context, tx *sql.Tx, batch []*objectWrite) error {
	var repos, shas, kinds []string
	var sizes []int64
	for _, r := range batch {
		repos = append(repos, r.repo)
		shas = append(shas, r.sha)
		kinds = append(kinds, r.kind)
		sizes = append(sizes, r.size)
	}
	// 优先沿用已有仓库映射。未映射的物理键按固定顺序预留。
	rows, err := tx.QueryContext(ctx, `WITH input AS (
    SELECT * FROM unnest($1::text[],$2::text[],$3::text[],$4::bigint[]) WITH ORDINALITY i(repo,sha,kind,sz,n)
), mapped AS MATERIALIZED (
    SELECT i.n,b.blob_id,b.object_key,b.byte_size,b.storage_encoding,b.verification_status
    FROM input i JOIN mirror.repository_objects o ON (o.repo_id,o.sha256)=(i.repo,i.sha)
    JOIN mirror.blobs b USING(blob_id)
), added AS (
    INSERT INTO mirror.blobs(blob_kind,hash_algorithm,content_hash,object_key,byte_size,storage_sha256,verification_status,first_seen_at,last_seen_at)
    SELECT kind,'sha256',sha,kind||'/'||left(sha,2)||'/'||sha,sz,sha,'pending',now(),now()
    FROM input WHERE n NOT IN (SELECT n FROM mapped)
    ORDER BY kind,sha,n ON CONFLICT(blob_kind,hash_algorithm,content_hash) DO NOTHING
    RETURNING blob_kind,content_hash,blob_id,object_key,byte_size,storage_encoding,verification_status
)
SELECT n,blob_id,object_key,byte_size,storage_encoding,verification_status='verified',NULL::text FROM mapped
UNION ALL
SELECT i.n,a.blob_id,a.object_key,a.byte_size,a.storage_encoding,false,a.content_hash
FROM input i JOIN added a ON (a.blob_kind,a.content_hash)=(i.kind,i.sha)
WHERE i.n NOT IN (SELECT n FROM mapped)`, pq.Array(repos), pq.Array(shas), pq.Array(kinds), pq.Array(sizes))
	if err != nil {
		return err
	}
	for _, r := range batch {
		r.id = 0
	}
	if err = scanReservations(rows, batch); err != nil {
		return err
	}
	// ON CONFLICT 等待并发写入后，需要新语句的 READ COMMITTED 快照。
	var missing []int64
	for i, r := range batch {
		if r.id == 0 {
			missing = append(missing, int64(i+1))
		}
	}
	if len(missing) == 0 {
		return nil
	}
	rows, err = tx.QueryContext(ctx, `
SELECT i.n,b.blob_id,b.object_key,b.byte_size,b.storage_encoding,false,b.storage_sha256
FROM unnest($1::text[],$2::text[]) WITH ORDINALITY i(kind,sha,n)
JOIN mirror.blobs b ON b.blob_kind=i.kind AND b.hash_algorithm='sha256' AND b.content_hash=i.sha
WHERE i.n=ANY($3::bigint[]) ORDER BY b.blob_id FOR UPDATE OF b`, pq.Array(kinds), pq.Array(shas), pq.Array(missing))
	if err != nil {
		return err
	}
	if err = scanReservations(rows, batch); err != nil {
		return err
	}
	for _, n := range missing {
		if batch[n-1].id == 0 {
			return sql.ErrNoRows
		}
	}
	return nil
}

func scanReservations(rows *sql.Rows, batch []*objectWrite) error {
	defer rows.Close()
	for rows.Next() {
		var n int
		var id, size int64
		var key, encoding string
		var verified bool
		var digest sql.NullString
		if err := rows.Scan(&n, &id, &key, &size, &encoding, &verified, &digest); err != nil {
			return err
		}
		r := batch[n-1]
		if encoding != "identity" {
			return errObjectConflict
		}
		if size != r.size || digest.Valid && digest.String != r.sha {
			return ErrHashMismatch
		}
		r.id, r.key, r.verified = id, key, verified
	}
	return rows.Err()
}

func publishObjects(ctx context.Context, tx *sql.Tx, batch []*objectWrite) error {
	var repos, shas, md5s []string
	var ids []int64
	for _, r := range batch {
		r.created = false
		repos = append(repos, r.repo)
		shas = append(shas, r.sha)
		ids = append(ids, r.id)
		md5s = append(md5s, r.md5)
	}
	// 和发布快照保持相同锁顺序，先仓库后 blob。
	if _, err := tx.ExecContext(ctx, `SELECT repo_id FROM mirror.repositories
WHERE repo_id=ANY($1::text[]) ORDER BY repo_id FOR KEY SHARE`, pq.Array(repos)); err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `WITH input AS (
    SELECT * FROM unnest($1::text[],$2::text[],$3::bigint[],$4::text[]) WITH ORDINALITY i(repo,sha,id,md5,n)
), locked AS MATERIALIZED (
    SELECT blob_id FROM mirror.blobs WHERE blob_id=ANY($3::bigint[]) ORDER BY blob_id FOR UPDATE
), verified AS (
    UPDATE mirror.blobs b SET verification_status='verified',last_seen_at=now(),
        last_verified_at=GREATEST(clock_timestamp(),b.last_verified_at+interval '1 microsecond')
    FROM locked l WHERE b.blob_id=l.blob_id RETURNING b.blob_id
), added AS (
    INSERT INTO mirror.repository_objects(repo_id,sha256,blob_id)
    SELECT repo,sha,id FROM input JOIN verified ON blob_id=id ORDER BY repo,sha,n
    ON CONFLICT(repo_id,sha256) DO NOTHING RETURNING repo_id,sha256,blob_id
), digests AS (
    INSERT INTO mirror.blob_digests(blob_id,algorithm,digest,verified_at)
    SELECT id,'md5',md5,now() FROM input JOIN verified ON blob_id=id WHERE md5<>'' ORDER BY id,n
    ON CONFLICT DO NOTHING
)
SELECT min(n) FROM input JOIN added ON (repo,sha,id)=(repo_id,sha256,blob_id)
GROUP BY repo,sha`, pq.Array(repos), pq.Array(shas), pq.Array(ids), pq.Array(md5s))
	if err != nil {
		return err
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var n int
		if err := rows.Scan(&n); err != nil {
			return err
		}
		batch[n-1].created = true
		count++
	}
	if err = rows.Err(); err != nil || count == len(batch) {
		return err
	}
	// 冲突可能来自并发协商，必须确认每条引用都指向预留的物理键。
	var matched int
	err = tx.QueryRowContext(ctx, `SELECT count(*) FROM unnest($1::text[],$2::text[],$3::bigint[]) i(repo,sha,id)
JOIN mirror.repository_objects o ON (o.repo_id,o.sha256,o.blob_id)=(i.repo,i.sha,i.id)`, pq.Array(repos), pq.Array(shas), pq.Array(ids)).Scan(&matched)
	if err != nil {
		return err
	}
	if matched != len(batch) {
		return errObjectConflict
	}
	return nil
}
