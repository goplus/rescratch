package storage

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lib/pq"

	"github.com/goplus/rescratch/model"
)

type failOnceUploadBackend struct {
	objectBackend
	puts int
}

func (b *failOnceUploadBackend) put(ctx context.Context, key, stagedFile string) error {
	b.puts++
	if b.puts == 1 {
		return ErrUnavailable
	}
	return b.objectBackend.put(ctx, key, stagedFile)
}

func TestConcurrentObjectReuseKeepsConsistentMapping(t *testing.T) {
	ctx := t.Context()
	snapshots := NewSnapshots(newSnapshotTestDB(t))
	const target = "concurrent-target"
	if _, err := snapshots.CreateRepository(ctx, target); err != nil {
		t.Fatal(err)
	}
	objects, err := OpenLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	data := []byte("shared asset bytes")
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	md5Digest := fmt.Sprintf("%x", md5.Sum(data))
	origins := []string{"concurrent-1", "concurrent-2", "concurrent-3"}
	for _, origin := range origins {
		if _, err := snapshots.CreateRepository(ctx, origin); err != nil {
			t.Fatal(err)
		}
		if _, err := objects.Upload(ctx, origin, digest, md5Digest, int64(len(data)), bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
	// 多来源并发复用同一对象，同时有一个同字节补传，结束后映射必须仍指向可用对象。
	var wg sync.WaitGroup
	errs := make(chan error, len(origins)+1)
	for _, origin := range origins {
		origin := origin
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := objects.checkScoped(ctx, target, []ObjectQuery{{Algorithm: model.HashAlgorithmMD5, Digest: md5Digest}}, []string{origin}, "concurrent-")
			if err != nil {
				errs <- err
				return
			}
			if len(result.Available) != 1 || result.Available[0].SHA256 != digest {
				errs <- fmt.Errorf("reuse from %s returned %+v", origin, result)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if _, err := objects.Upload(ctx, target, digest, md5Digest, int64(len(data)), bytes.NewReader(data)); err != nil {
			errs <- err
		}
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	body, size, err := objects.OpenObject(ctx, target, digest)
	if err != nil || size != int64(len(data)) {
		t.Fatalf("target reference after concurrent reuse: size=%d err=%v", size, err)
	}
	defer body.Close()
	got, err := io.ReadAll(body)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("target bytes: %d bytes, %v", len(got), err)
	}
	var mappings int
	if err := snapshots.db.QueryRowContext(ctx, `SELECT count(*) FROM mirror.repository_objects WHERE repo_id=$1 AND sha256=$2`, target, digest).Scan(&mappings); err != nil || mappings != 1 {
		t.Fatalf("target mappings=%d err=%v", mappings, err)
	}
}

func TestFailedAssetUploadCanBeRetried(t *testing.T) {
	snapshots := NewSnapshots(newSnapshotTestDB(t))
	ctx := t.Context()
	const repo = "retry"
	if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
		t.Fatal(err)
	}
	objects, err := OpenLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	backend := &failOnceUploadBackend{objectBackend: objects.backend}
	objects.backend = backend
	raw := []byte("asset to retry")
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	md5Digest := fmt.Sprintf("%x", md5.Sum(raw))
	upload := func() (bool, error) {
		return objects.Upload(ctx, repo, digest, md5Digest, int64(len(raw)), bytes.NewReader(raw))
	}
	if created, err := upload(); created || !errors.Is(err, ErrUnavailable) {
		t.Fatalf("failed upload: created=%v err=%v", created, err)
	}
	if _, _, err := objects.OpenObject(ctx, repo, digest); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("failed upload published a reference: %v", err)
	}
	if created, err := upload(); !created || err != nil {
		t.Fatalf("retry: created=%v err=%v", created, err)
	}
	if created, err := upload(); created || err != nil || backend.puts != 2 {
		t.Fatalf("healthy replay: created=%v puts=%d err=%v", created, backend.puts, err)
	}
	body, size, err := objects.OpenObject(ctx, repo, digest)
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	got, err := io.ReadAll(body)
	if err != nil || size != int64(len(raw)) || !bytes.Equal(got, raw) {
		t.Fatalf("retried asset size=%d bytes=%q err=%v", size, got, err)
	}
}

func TestObjectReuseHonorsReadableRepositoryScope(t *testing.T) {
	ctx := t.Context()
	snapshots := NewSnapshots(newSnapshotTestDB(t))
	const target = "work-100"
	if _, err := snapshots.CreateRepository(ctx, target); err != nil {
		t.Fatal(err)
	}
	objects, err := OpenLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })

	for _, tc := range []struct {
		origin string
		want   bool
	}{
		{"work-1", true},
		{"work-9223372036854775807", true},
		{"explicit", true},
		{"private", false},
		{"work-0", false},
		{"work-01", false},
		{"work--1", false},
		{"work-1backup", false},
		{"work-9223372036854775808", false},
		{"work-10000000000000000000", false},
	} {
		t.Run(tc.origin, func(t *testing.T) {
			if _, err := snapshots.CreateRepository(ctx, tc.origin); err != nil {
				t.Fatal(err)
			}
			// 每个来源使用不同文件，前一个用例在目标仓中复用的文件不会影响判断。
			data := []byte(tc.origin)
			digest := fmt.Sprintf("%x", sha256.Sum256(data))
			md5Digest := fmt.Sprintf("%x", md5.Sum(data))
			if _, err := objects.Upload(ctx, tc.origin, digest, md5Digest, int64(len(data)), bytes.NewReader(data)); err != nil {
				t.Fatal(err)
			}
			queries := []ObjectQuery{{Algorithm: model.HashAlgorithmMD5, Digest: md5Digest}}
			static, err := objects.Check(ctx, target, queries, []string{"explicit"})
			if err != nil || (len(static.Available) == 1) != (tc.origin == "explicit") {
				t.Fatalf("static access: %+v, %v", static, err)
			}
			result, err := objects.checkScoped(ctx, target, queries, []string{"explicit"}, "work-")
			if err != nil {
				t.Fatal(err)
			}
			if tc.want {
				if len(result.Available) != 1 || result.Available[0].SHA256 != digest || len(result.Missing) != 0 {
					t.Fatalf("expected readable object: %+v", result)
				}
			} else {
				if len(result.Available) != 0 || len(result.Missing) != 1 {
					t.Fatalf("inaccessible origin matched: %+v", result)
				}
				if _, _, err := objects.OpenObject(ctx, target, digest); !errors.Is(err, ErrObjectNotFound) {
					t.Fatalf("unexpected target reference: %v", err)
				}
			}
		})
	}
}

func TestSharedObjectCheckDoesNotOverwriteConcurrentRepair(t *testing.T) {
	snapshots := NewSnapshots(newSnapshotTestDB(t))
	ctx := t.Context()
	for _, repo := range []string{"source", "other", "target"} {
		if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	objects, err := OpenLocalObjects(snapshots, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	raw := []byte("shared asset")
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	md5Digest := fmt.Sprintf("%x", md5.Sum(raw))
	upload := func() (bool, error) {
		return objects.Upload(ctx, "source", digest, md5Digest, int64(len(raw)), bytes.NewReader(raw))
	}
	if created, err := upload(); !created || err != nil {
		t.Fatalf("initial upload: created=%v err=%v", created, err)
	}
	queries := []ObjectQuery{{Algorithm: model.HashAlgorithmMD5, Digest: md5Digest}}
	if result, err := objects.Check(ctx, "other", queries, []string{"source"}); err != nil || len(result.Available) != 1 {
		t.Fatalf("reuse in second source: %+v, %v", result, err)
	}
	key := filepath.Join(dir, "repository", digest[:2], digest)
	if err := os.Remove(key); err != nil {
		t.Fatal(err)
	}
	original := objects.backend
	racingCheck := 0
	objects.backend = checkBackend{
		objectBackend: original,
		checkObject: func(ctx context.Context, key string, size int64) error {
			if racingCheck > 0 {
				return original.check(ctx, key, size)
			}
			racingCheck++
			observed := original.check(ctx, key, size)
			if !errors.Is(observed, fs.ErrNotExist) {
				t.Fatalf("expected a missing physical object: %v", observed)
			}
			// 协商刚拿到缺件结果，另一请求已完成原摘要补传。
			if created, err := upload(); created || err != nil {
				t.Fatalf("concurrent repair: created=%v err=%v", created, err)
			}
			return observed
		},
	}
	repos := []string{"source", "other"}
	if result, err := objects.Check(ctx, "target", queries, repos); err != nil || len(result.Missing) != 1 {
		t.Fatalf("expected one observation of the shared object: %+v, %v", result, err)
	}
	objects.backend = original
	if result, err := objects.Check(ctx, "target", queries, repos); err != nil || len(result.Available) != 1 {
		t.Fatalf("stale observation overrode the repair: %+v, %v", result, err)
	}
}

type downloadBackend struct {
	objectBackend
	openObject func(context.Context, string, int64) (io.ReadCloser, error)
}

func (b downloadBackend) open(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
	return b.openObject(ctx, key, size)
}

func TestDownloadFailurePreservesVerifiedObject(t *testing.T) {
	snapshots := NewSnapshots(newSnapshotTestDB(t))
	ctx := t.Context()
	const repo = "download"
	if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	objects, err := OpenLocalObjects(snapshots, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	raw := []byte("downloaded object")
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	upload := func() (bool, error) {
		return objects.Upload(ctx, repo, digest, "", int64(len(raw)), bytes.NewReader(raw))
	}
	if created, err := upload(); !created || err != nil {
		t.Fatalf("initial upload: created=%v err=%v", created, err)
	}
	original := objects.backend
	for _, name := range []string{"temporary timeout", "missing result after concurrent repair"} {
		t.Run(name, func(t *testing.T) {
			defer func() { objects.backend = original }()
			objects.backend = downloadBackend{
				objectBackend: original,
				openObject: func(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
					if name == "temporary timeout" {
						return nil, context.DeadlineExceeded
					}
					if err := os.Remove(filepath.Join(dir, key)); err != nil {
						t.Fatal(err)
					}
					body, observed := original.open(ctx, key, size)
					if body != nil || !errors.Is(observed, fs.ErrNotExist) {
						t.Fatalf("expected missing object: %v", observed)
					}
					// 下载已观察到缺件，另一请求在状态更新前完成补传。
					objects.backend = original
					if created, err := upload(); created || err != nil {
						t.Fatalf("concurrent repair: created=%v err=%v", created, err)
					}
					return nil, observed
				},
			}
			_, _, err := objects.OpenObject(ctx, repo, digest)
			if !errors.Is(err, ErrUnavailable) || errors.Is(err, ErrObjectUnverified) != (name != "temporary timeout") {
				t.Fatalf("wrong classification for failed download: %v", err)
			}
			objects.backend = original
			body, _, err := objects.OpenObject(ctx, repo, digest)
			if err != nil {
				t.Fatalf("valid object became unavailable: %v", err)
			}
			defer body.Close()
			got, err := io.ReadAll(body)
			if err != nil || !bytes.Equal(got, raw) {
				t.Fatalf("download after failure: bytes=%q err=%v", got, err)
			}
		})
	}
}

type blockingUploadBackend struct {
	objectBackend
	started chan struct{}
	release chan struct{}
}

func (b *blockingUploadBackend) put(ctx context.Context, _, _ string) error {
	select {
	case b.started <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-b.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestUploadReservesMD5WithoutHoldingDatabaseConnection(t *testing.T) {
	db := newSnapshotTestDB(t)
	db.SetMaxOpenConns(1)
	snapshots := NewSnapshots(db)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for _, repo := range []string{"first", "second"} {
		if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
			t.Fatal(err)
		}
	}
	file := registerSnapshotFixture(t, db, "first", "raw.bin")
	backend := &blockingUploadBackend{started: make(chan struct{}), release: make(chan struct{})}
	objects := &Objects{snapshots: snapshots, backend: backend}
	md5Digest := strings.Repeat("a", 32)
	digest := strings.Repeat("b", 64)
	finished := make(chan error, 1)
	go func() {
		_, err := objects.install(ctx, "first", digest, md5Digest, "unused", 1)
		finished <- err
	}()
	defer func() {
		close(backend.release)
		if err := <-finished; err != nil && !t.Failed() {
			t.Errorf("publish uploaded object: %v", err)
		}
	}()
	select {
	case <-backend.started:
	case <-ctx.Done():
		t.Fatal("upload did not reach the backend")
	}
	if _, _, err := snapshots.Commit(ctx, "first", "ready", SnapshotRequest{
		Mode: model.CommitModeMain, Files: []model.RepositoryFile{file},
	}); err != nil {
		t.Fatalf("commit while backend upload is blocked: %v", err)
	}
	if _, _, err := objects.OpenObject(ctx, "first", digest); !errors.Is(err, ErrObjectNotFound) {
		t.Fatalf("pending object was exposed: %v", err)
	}
	// MD5 is auxiliary: a different SHA may reserve a separate physical key.
	if _, _, _, err := objects.reserveBlob(ctx, "second", strings.Repeat("c", 64), 1); err != nil {
		t.Fatal(err)
	}
}

func TestCheckRejectsOversizedBatchBeforeDatabaseAccess(t *testing.T) {
	objects := &Objects{}
	queries := make([]ObjectQuery, maxCheckObjects+1)
	for i := range queries {
		queries[i] = ObjectQuery{Algorithm: model.HashAlgorithmMD5, Digest: strings.Repeat("a", 32)}
	}
	if _, err := objects.Check(t.Context(), "test-repo", queries, nil); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("oversized batch error: %v", err)
	}
}

func TestObjectReuseReturnsSameBlobOnRepeatedCheck(t *testing.T) {
	ctx := t.Context()
	snapshots := NewSnapshots(newSnapshotTestDB(t))
	for _, repo := range []string{"origin", "target"} {
		if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
			t.Fatal(err)
		}
	}
	objects, err := OpenLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	raw := []byte("stable asset bytes")
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	md5Digest := fmt.Sprintf("%x", md5.Sum(raw))
	if _, err := objects.Upload(ctx, "origin", digest, md5Digest, int64(len(raw)), bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	queries := []ObjectQuery{{Algorithm: model.HashAlgorithmMD5, Digest: md5Digest}}
	for attempt := range 2 {
		result, err := objects.Check(ctx, "target", queries, []string{"origin"})
		if err != nil {
			t.Fatalf("check %d: %v", attempt, err)
		}
		if len(result.Available) != 1 || result.Available[0].SHA256 != digest || result.Available[0].Size != int64(len(raw)) {
			t.Fatalf("check %d reused %+v, want sha256 %s", attempt, result.Available, digest)
		}
	}
	// 第二次 check 命中已有目标引用，不应新增映射。
	var mappings int
	if err := snapshots.db.QueryRowContext(ctx,
		`SELECT count(*) FROM mirror.repository_objects WHERE repo_id = 'target' AND sha256 = $1`, digest).Scan(&mappings); err != nil || mappings != 1 {
		t.Fatalf("target mappings=%d err=%v", mappings, err)
	}
}

func TestObjectReuseRejectsAmbiguousMD5(t *testing.T) {
	ctx := t.Context()
	snapshots := NewSnapshots(newSnapshotTestDB(t))
	for _, repo := range []string{"origin-a", "origin-b", "target"} {
		if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
			t.Fatal(err)
		}
	}
	objects, err := OpenLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	first := []byte("asset bytes A")
	second := []byte("asset bytes B")
	shaA := fmt.Sprintf("%x", sha256.Sum256(first))
	shaB := fmt.Sprintf("%x", sha256.Sum256(second))
	md5A := fmt.Sprintf("%x", md5.Sum(first))
	for repo, data := range map[string][]byte{"origin-a": first, "origin-b": second} {
		digest := fmt.Sprintf("%x", sha256.Sum256(data))
		if _, err := objects.Upload(ctx, repo, digest, fmt.Sprintf("%x", md5.Sum(data)), int64(len(data)), bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}
	// 同一个 md5 指向两份内容不同的物理对象：无法判断该复用哪一个，按缺件处理。
	if _, err := snapshots.db.ExecContext(ctx, `
UPDATE mirror.blob_digests AS d SET digest = $1
FROM mirror.repository_objects AS o
WHERE o.repo_id = 'origin-b' AND o.sha256 = $2 AND d.blob_id = o.blob_id`, md5A, shaB); err != nil {
		t.Fatal(err)
	}
	result, err := objects.Check(ctx, "target", []ObjectQuery{{Algorithm: model.HashAlgorithmMD5, Digest: md5A}}, []string{"origin-a", "origin-b"})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Available) != 0 || len(result.Missing) != 1 {
		t.Fatalf("ambiguous md5 resolved to a physical object: %+v", result)
	}
	var mappings int
	if err := snapshots.db.QueryRowContext(ctx,
		`SELECT count(*) FROM mirror.repository_objects WHERE repo_id = 'target' AND sha256 = ANY($1::text[])`,
		pq.Array([]string{shaA, shaB})).Scan(&mappings); err != nil || mappings != 0 {
		t.Fatalf("ambiguous md5 created mappings=%d err=%v", mappings, err)
	}
}

// TestObjectReuseCostDoesNotGrowWithArchiveSize 守住 #75：复用查询必须先用摘要
// 索引收敛候选，不能因为仓库范围条件退化成全表有序扫描。
func TestObjectReuseCostDoesNotGrowWithArchiveSize(t *testing.T) {
	ctx := t.Context()
	snapshots := NewSnapshots(newSnapshotTestDB(t))
	db := snapshots.db
	dir := t.TempDir()
	objects, err := OpenLocalObjects(snapshots, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })

	// 1,000 个编号仓库、50,000 个已归档对象，规模与千项轮次同量级或更大。
	if _, err := db.ExecContext(ctx, `
INSERT INTO mirror.repositories (repo_id)
SELECT 'work-' || g FROM generate_series(1, 1000) AS g`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `
INSERT INTO mirror.blobs (blob_kind, hash_algorithm, content_hash, object_key, byte_size, first_seen_at, last_seen_at)
SELECT 'repository', 'sha256', seed.sha, 'repository/' || substr(seed.sha, 1, 2) || '/' || seed.sha, 8, now(), now()
FROM (SELECT encode(sha256(('archive-' || g)::bytea), 'hex') AS sha FROM generate_series(1, 50000) AS g) AS seed`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `
INSERT INTO mirror.repository_objects (repo_id, sha256, blob_id)
SELECT 'work-' || (blob.g % 1000 + 1), blob.content_hash, blob.blob_id
FROM (SELECT row_number() OVER () AS g, blob_id, content_hash FROM mirror.blobs) AS blob`); err != nil {
		t.Fatal(err)
	}

	// 给 work-1 的一份对象挂上 md5 摘要，模拟素材复用命中。
	md5Digest := fmt.Sprintf("%x", md5.Sum([]byte("archive-1")))
	if _, err := db.ExecContext(ctx, `
INSERT INTO mirror.blob_digests (blob_id, algorithm, digest, verified_at)
SELECT o.blob_id, 'md5', $1, now()
FROM mirror.repository_objects AS o
WHERE o.repo_id = 'work-1'
ORDER BY o.sha256
LIMIT 1`, md5Digest); err != nil {
		t.Fatal(err)
	}
	var targetSHA string
	var targetSize int64
	if err := db.QueryRowContext(ctx, `
SELECT o.sha256, b.byte_size
FROM mirror.blob_digests AS d
JOIN mirror.repository_objects AS o USING (blob_id)
JOIN mirror.blobs AS b USING (blob_id)
WHERE d.digest = $1 AND o.repo_id = 'work-1'`, md5Digest).Scan(&targetSHA, &targetSize); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "repository", targetSHA[:2], targetSHA)
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, make([]byte, targetSize), 0o644); err != nil {
		t.Fatal(err)
	}

	queries := []ObjectQuery{
		{Algorithm: model.HashAlgorithmMD5, Digest: md5Digest},
		{Algorithm: model.HashAlgorithmMD5, Digest: strings.Repeat("0", 32)},
	}
	const rounds = 6
	started := time.Now()
	for range rounds {
		result, err := objects.checkScoped(ctx, "work-1", queries, nil, "work-")
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Available) != 1 || len(result.Missing) != 1 {
			t.Fatalf("reuse over 50k objects returned %+v", result)
		}
	}
	elapsed := time.Since(started)
	t.Logf("%d rounds over %d repository objects took %s", rounds, 50000, elapsed)
	// 全表扫描时单次 50,000 行约 2.5 秒，12 次查询要 30 秒以上。
	if elapsed > 2*time.Second {
		t.Fatalf("%d rounds of reuse took %s, digest lookup no longer narrows the candidate set", rounds, elapsed)
	}
}

