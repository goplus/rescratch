package postgres

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/goplus/rescratch/internal/testpostgres"

	"github.com/lib/pq"
)

func TestObjectBatchReservationAndPublication(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	ctx := t.Context()
	for _, repo := range []string{"a", "b"} {
		if _, err := db.ExecContext(ctx, "INSERT INTO mirror.repositories(repo_id) VALUES ($1) ON CONFLICT DO NOTHING", repo); err != nil {
			t.Fatal(err)
		}
	}
	request := func(repo, hex string) *objectWrite {
		return &objectWrite{ctx: ctx, repo: repo, sha: strings.Repeat(hex, 64), kind: "repository", size: 1, md5: strings.Repeat(hex, 32), done: make(chan error, 1)}
	}
	run := func(write objectStatement, requests ...*objectWrite) {
		t.Helper()
		executeObjects(db, write, append([]*objectWrite(nil), requests...))
		for _, r := range requests {
			if err := <-r.done; err != nil {
				t.Fatal(err)
			}
		}
	}
	a, dup, b, other := request("a", "a"), request("a", "a"), request("b", "a"), request("a", "b")
	run(reserveObjects, a, dup, b, other)
	if a.id == 0 || a.id != dup.id || a.id != b.id || other.id == a.id || a.key != "repository/aa/"+a.sha || a.verified {
		t.Fatal("incorrect pending reservations")
	}
	run(reserveObjects, a, other)
	run(publishObjects, a, dup, b)
	if !a.created || dup.created || !b.created {
		t.Fatal("expected one creation per repository")
	}
	run(reserveObjects, a, b, other)
	if !a.verified || !b.verified || other.verified {
		t.Fatal("incorrect verified state")
	}
	run(publishObjects, a, b)
	if a.created || b.created {
		t.Fatal("replay created another reference")
	}

	// 错误映射不能把另一个 pending 对象标为已验证，也不能阻止同批正确的登记。
	conflict := request("a", "a")
	conflict.id = other.id
	good := request("b", "c")
	run(reserveObjects, good)
	executeObjects(db, publishObjects, []*objectWrite{conflict, good})
	if err := <-conflict.done; !errors.Is(err, ErrUnavailable) {
		t.Fatalf("conflict: %v", err)
	}
	if err := <-good.done; err != nil || !good.created {
		t.Fatalf("valid publication: %v", err)
	}
	var status string
	var count int
	if err := db.QueryRowContext(ctx, `SELECT verification_status,(SELECT count(*) FROM mirror.blob_digests) FROM mirror.blobs WHERE blob_id=$1`, other.id).Scan(&status, &count); err != nil || status != "pending" || count != 2 {
		t.Fatalf("status=%s digests=%d err=%v", status, count, err)
	}

	bad := request("a", "a")
	bad.size++
	executeObjects(db, reserveObjects, []*objectWrite{bad, other})
	if err := <-bad.done; !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("size conflict: %v", err)
	}
	if err := <-other.done; err != nil {
		t.Fatal(err)
	}
}

func TestObjectQueueCoalescesAndCancels(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var q objectQueue
	started, release := make(chan struct{}), make(chan struct{})
	var sizes []int
	write := func(ctx context.Context, tx *sql.Tx, batch []*objectWrite) error {
		sizes = append(sizes, len(batch))
		if len(sizes) == 1 {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	done := make(chan error, 3)
	submit := func() { done <- q.submit(&objectWrite{ctx: ctx}, db, write) }
	go submit()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go submit()
	go submit()
	queued, stop := context.WithCancel(ctx)
	defer stop()
	canceled := make(chan error, 1)
	go func() { canceled <- q.submit(&objectWrite{ctx: queued}, db, write) }()
	for {
		q.mu.Lock()
		n := len(q.pending)
		q.mu.Unlock()
		if n == 3 {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	stop()
	if err := <-canceled; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(release)
	for range 3 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if len(sizes) != 2 || sizes[0] != 1 || sizes[1] != 2 {
		t.Fatalf("batch sizes %v", sizes)
	}

	objects, err := openAttachments(db, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err = objects.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = objects.upload(ctx, "a", strings.Repeat("a", 64), "", 0, strings.NewReader(""), "avatar"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("after close: %v", err)
	}
}

func TestObjectQueueRepositoryLock(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var q objectQueue
	// 两个仓库使用相同的分片编号。
	a := &objectWrite{ctx: ctx, repo: "a", sha: strings.Repeat("a", 64)}
	b := &objectWrite{ctx: ctx, repo: "b", sha: strings.Repeat("c", 64)}
	for _, r := range []*objectWrite{a, b} {
		if _, err := db.ExecContext(ctx, "INSERT INTO mirror.repositories(repo_id) VALUES ($1) ON CONFLICT DO NOTHING", r.repo); err != nil {
			t.Fatal(err)
		}
		r.kind = "repository"
		if err := q.submit(r, db, reserveObjects); err != nil {
			t.Fatal(err)
		}
	}
	lock, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err = lock.ExecContext(ctx, "SELECT repo_id FROM mirror.repositories WHERE repo_id='a' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	write := func(ctx context.Context, tx *sql.Tx, batch []*objectWrite) error {
		if batch[0] == a {
			close(started)
		}
		return publishObjects(ctx, tx, batch)
	}
	done := make(chan error, 1)
	go func() { done <- q.submit(a, db, write) }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	err = q.submit(b, db, write)
	if err != nil || !b.created {
		t.Errorf("b before unlock: %v", err)
	}
	select {
	case err := <-done:
		t.Fatalf("a finished while locked: %v", err)
	default:
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || !a.created {
		t.Fatalf("a after unlock: %v", err)
	}
}

func TestObjectBatchFailureIsolation(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	ctx := t.Context()
	request := func(ctx context.Context) *objectWrite { return &objectWrite{ctx: ctx, done: make(chan error, 1)} }
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	first, second, third := request(canceled), request(ctx), request(ctx)
	calls := 0
	executeObjects(db, func(ctx context.Context, tx *sql.Tx, batch []*objectWrite) error {
		calls++
		cancel()
		if ctx.Err() != nil || len(batch) != 4-calls {
			t.Fatalf("call %d size %d ctx %v", calls, len(batch), ctx.Err())
		}
		return nil
	}, []*objectWrite{first, second, third})
	if !errors.Is(<-first.done, context.Canceled) || <-second.done != nil || <-third.done != nil || calls != 2 {
		t.Fatal("cancellation affected survivors")
	}

	for _, fault := range []error{errors.New("connection lost"), ErrUnavailable, &pq.Error{Code: "40P01"}, &pq.Error{Code: "57014"}} {
		calls = 0
		a, b := request(ctx), request(ctx)
		executeObjects(db, func(context.Context, *sql.Tx, []*objectWrite) error { calls++; return fault }, []*objectWrite{a, b})
		if <-a.done != fault || <-b.done != fault || calls != 1 {
			t.Fatalf("%v: %d attempts", fault, calls)
		}
	}

	// 同样的唯一约束错误发生在 COMMIT 时，禁止拆批重放。
	calls = 0
	a, b := request(ctx), request(ctx)
	executeObjects(db, func(ctx context.Context, tx *sql.Tx, _ []*objectWrite) error {
		calls++
		_, err := tx.ExecContext(ctx, "CREATE TEMP TABLE deferred_test (id int UNIQUE DEFERRABLE INITIALLY DEFERRED) ON COMMIT DROP; INSERT INTO deferred_test VALUES (1),(1)")
		return err
	}, []*objectWrite{a, b})
	var pg *pq.Error
	if err := <-a.done; !errors.As(err, &pg) || pg.Code != "23505" || <-b.done != err || calls != 1 {
		t.Fatalf("commit: %v attempts %d", err, calls)
	}
}

func TestObjectQueueWorkerLimit(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var q objectQueue
	started := make(chan struct{}, objectWorkers+1)
	release := make(chan struct{})
	done := make(chan error, objectWorkers+1)
	write := func(ctx context.Context, _ *sql.Tx, _ []*objectWrite) error {
		started <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// 第一对在同仓库的不同对象分片，其余请求各用独立仓库。
	for _, key := range []string{"aa", "ab", "ba", "ca", "da"} {
		go func() { done <- q.submit(&objectWrite{ctx: ctx, repo: key[:1], sha: key[1:]}, db, write) }()
	}
	for range objectWorkers {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	for {
		q.mu.Lock()
		running, queued := len(q.running), len(q.pending)
		q.mu.Unlock()
		if running > objectWorkers || ctx.Err() != nil {
			t.Fatalf("running=%d queued=%d", running, queued)
		}
		if queued == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	for range objectWorkers + 1 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
}
