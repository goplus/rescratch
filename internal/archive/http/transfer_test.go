package archivehttp

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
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
