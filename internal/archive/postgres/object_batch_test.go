package postgres

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestObjectBatchReservationAndPublication(t *testing.T) {
	db := newSnapshotTestDB(t)
	ctx := t.Context()
	for _, repo := range []string{"a", "b"} {
		if _, err := NewSnapshots(db).CreateRepository(ctx, repo); err != nil {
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
	db := newSnapshotTestDB(t)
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

	objects, err := OpenLocalObjects(NewSnapshots(db), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err = objects.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = objects.Upload(ctx, "a", strings.Repeat("a", 64), "", 0, strings.NewReader("")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("after close: %v", err)
	}
}
