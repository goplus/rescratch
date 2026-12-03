package storage

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/goplus/rescratch/model"
)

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
	if _, err := objects.install(ctx, "second", strings.Repeat("c", 64), md5Digest, "unused", 1); !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("competing SHA-256 reached the backend or returned the wrong error: %v", err)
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
