package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/iotest"

	"github.com/goplus/rescratch/internal/archive/blob"
	"github.com/goplus/rescratch/internal/testpostgres"

	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
)

func TestVerifiedObjectStream(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")

	const repo = "stream"
	if _, err := db.ExecContext(ctx, "INSERT INTO mirror.repositories(repo_id) VALUES ($1)", repo); err != nil {
		t.Fatal(err)
	}
	objects, err := openAttachments(db, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	backend := objects.backend
	for _, tc := range []struct {
		name        string
		raw, served []byte
		wantPrefix  int
	}{
		{"same length", []byte("good"), []byte("g00d"), 2},
		{"short", []byte("good"), []byte("go"), 2},
		{"long", []byte("good"), []byte("good!"), 2},
		{"empty", nil, []byte("x"), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			digest := fmt.Sprintf("%x", sha256.Sum256(tc.raw))
			size := int64(len(tc.raw))
			upload := func() {
				t.Helper()
				if _, err := objects.upload(ctx, repo, digest, "", size, bytes.NewReader(tc.raw), archivebase.BlobKindAvatar); err != nil {
					t.Fatal(err)
				}
			}
			upload()
			opens := 0
			objects.backend = downloadBackend{objectBackend: backend, openObject: func(context.Context, string, int64) (io.ReadCloser, error) {
				opens++
				return io.NopCloser(bytes.NewReader(tc.served)), nil
			}}
			defer func() { objects.backend = backend }()
			body, _, err := objects.OpenObject(ctx, repo, digest)
			var sent int
			if err == nil {
				var buf [2]byte
				for err == nil {
					var n int
					n, err = body.Read(buf[:])
					if err != nil && n != 0 {
						t.Fatalf("returned %d final bytes with %v", n, err)
					}
					sent += n
				}
				body.Close()
			}
			if !errors.Is(err, ErrObjectUnverified) || sent != tc.wantPrefix {
				t.Fatalf("delivered %d bytes with %v", sent, err)
			}
			var status string
			if err = db.QueryRow(`SELECT b.verification_status FROM mirror.repository_objects r JOIN mirror.blobs b USING(blob_id) WHERE r.repo_id=$1 AND r.sha256=$2`, repo, digest).Scan(&status); err != nil || status != "bad_hash" {
				t.Fatalf("status=%s error=%v", status, err)
			}
			before := opens
			if _, _, err = objects.OpenObject(ctx, repo, digest); !errors.Is(err, ErrObjectUnverified) || opens != before || before != 1 {
				t.Fatalf("known bad object opened again: opens=%d err=%v", opens, err)
			}
			objects.backend = backend
			upload()
			body, _, err = objects.OpenObject(ctx, repo, digest)
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(body)
			body.Close()
			if err != nil || !bytes.Equal(got, tc.raw) {
				t.Fatalf("repaired bytes=%q err=%v", got, err)
			}
			t.Logf("delivered=%d/%d state=%s second_request_opens=%d repaired=%d", sent, size, status, opens-before, len(got))
		})
	}
}

func TestInterruptedDownloadPreservesVerifiedObject(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")

	const repo = "interrupted"
	if _, err := db.ExecContext(ctx, "INSERT INTO mirror.repositories(repo_id) VALUES ($1)", repo); err != nil {
		t.Fatal(err)
	}
	objects, err := openAttachments(db, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	backend := objects.backend
	raw := []byte("abcd")
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	if _, err := objects.upload(ctx, repo, digest, "", int64(len(raw)), bytes.NewReader(raw), archivebase.BlobKindAvatar); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		payload []byte
		want    error
	}{
		{"cancelled before read", raw, context.Canceled},
		{"interrupted before final bytes", raw[:2], context.DeadlineExceeded},
		{"interrupted while confirming EOF", raw, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			readCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			objects.backend = downloadBackend{objectBackend: backend, openObject: func(context.Context, string, int64) (io.ReadCloser, error) {
				return io.NopCloser(io.MultiReader(bytes.NewReader(tc.payload), iotest.ErrReader(tc.want))), nil
			}}
			defer func() { objects.backend = backend }()
			body, _, err := objects.OpenObject(readCtx, repo, digest)
			if err != nil {
				t.Fatal(err)
			}
			defer body.Close()
			if n, err := body.Read(nil); n != 0 || err != nil {
				t.Fatalf("empty read: %d %v", n, err)
			}
			if tc.want == context.Canceled {
				cancel()
			}
			got, err := io.ReadAll(body)
			if !errors.Is(err, tc.want) || len(got) >= len(raw) {
				t.Fatalf("interrupted transfer: %q %v", got, err)
			}
			var status string
			if err := db.QueryRow("SELECT verification_status FROM mirror.blobs WHERE content_hash=$1", digest).Scan(&status); err != nil || status != "verified" {
				t.Fatalf("object after interruption: %s %v", status, err)
			}
		})
	}
}

type downloadBackend struct {
	objectBackend
	openObject func(context.Context, string, int64) (io.ReadCloser, error)
}

func (b downloadBackend) Open(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
	return b.openObject(ctx, key, size)
}

type objectBackend = archive.Backend

func openAttachments(db *sql.DB, dir string) (*Objects, error) {
	b, err := blob.OpenLocal(dir)
	return NewObjects(db, b), err
}
