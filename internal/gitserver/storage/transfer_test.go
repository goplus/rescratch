package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/goplus/rescratch/internal/archive/blob"
	"github.com/goplus/rescratch/internal/archive/postgres"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/goplus/rescratch/internal/gitserver/repohttp"
)

const transferChunkDelay = 50 * time.Millisecond

type pacedReader struct {
	ctx     context.Context
	content []byte
	stall   bool
}

func (r *pacedReader) Read(p []byte) (int, error) {
	if len(r.content) == 0 {
		return 0, io.EOF
	}
	if r.stall {
		<-r.ctx.Done()
		return 0, r.ctx.Err()
	}
	timer := time.NewTimer(transferChunkDelay)
	defer timer.Stop()
	select {
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	case <-timer.C:
		p[0], r.content = r.content[0], r.content[1:]
		return 1, nil
	}
}

type pacedBackend struct {
	objectBackend
	content []byte
}

func (b pacedBackend) Put(ctx context.Context, key, stagedFile string) error {
	timer := time.NewTimer(150 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return b.objectBackend.Put(ctx, key, stagedFile)
	}
}

func (b pacedBackend) Open(ctx context.Context, _ string, _ int64) (io.ReadCloser, error) {
	return io.NopCloser(&pacedReader{ctx: ctx, content: b.content}), nil
}

func TestStorageTransfersOutliveServerDeadlines(t *testing.T) {
	snapshots := NewSnapshots(newSnapshotTestDB(t))
	if _, err := snapshots.CreateRepository(t.Context(), "demo"); err != nil {
		t.Fatal(err)
	}
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = backend.Close() })
	content := []byte("slow-transfer")
	objects := postgres.NewObjects(snapshots, pacedBackend{objectBackend: backend, content: content})
	const token = "test-service-token"
	handler := &storageHTTP{
		objects: objects, access: repohttp.NewAccess(map[string]string{"repository": token}, []string{"demo"}, nil),
		idleTimeout: 2 * time.Second,
	}
	server := httptest.NewUnstartedServer(handler.routes())
	// 14 个字节各间隔 50 ms，传输仍会跨过服务器的总时限。
	server.Config.ReadTimeout = 500 * time.Millisecond
	server.Config.WriteTimeout = 500 * time.Millisecond
	server.Start()
	defer server.Close()
	client := server.Client()
	client.Timeout = 5 * time.Second
	url := fmt.Sprintf("%s%sdemo/objects/%x", server.URL, InternalPrefix, sha256.Sum256(content))
	for _, method := range []string{http.MethodPut, http.MethodGet} {
		var source io.Reader
		if method == http.MethodPut {
			source = &pacedReader{ctx: t.Context(), content: content}
		}
		request, err := http.NewRequestWithContext(t.Context(), method, url, source)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer "+token)
		if method == http.MethodPut {
			request.ContentLength = int64(len(content))
			request.Header.Set("Content-Type", "application/octet-stream")
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatalf("%s transfer: %v", method, err)
		}
		body, err := io.ReadAll(response.Body)
		response.Body.Close()
		if method == http.MethodPut && (response.StatusCode != http.StatusCreated || err != nil) {
			t.Fatalf("upload status %d, body %s, read error %v", response.StatusCode, body, err)
		}
		if method == http.MethodGet && (response.StatusCode != http.StatusOK || err != nil || !bytes.Equal(body, content)) {
			t.Fatalf("download status %d, body %q, read error %v", response.StatusCode, body, err)
		}
	}
}

func TestStalledStorageDownloadIsInterrupted(t *testing.T) {
	handler := &storageHTTP{idleTimeout: 100 * time.Millisecond}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		err := handler.streamObject(w, r, func(ctx context.Context) (io.ReadCloser, int64, error) {
			return io.NopCloser(&pacedReader{ctx: ctx, content: []byte("x"), stall: true}), 1, nil
		})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	}))
	defer server.Close()
	client := server.Client()
	client.Timeout = 3 * time.Second
	response, err := client.Get(server.URL)
	if response != nil {
		defer response.Body.Close()
		_, err = io.ReadAll(response.Body)
	}
	if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected the server to interrupt the stalled response, got %v", err)
	}
}
