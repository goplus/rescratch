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
