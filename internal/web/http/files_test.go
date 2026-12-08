package web

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/web"
)

type objectReaderFunc func(context.Context, string) (io.ReadCloser, int64, error)

func (f objectReaderFunc) OpenObject(ctx context.Context, repo, digest string) (io.ReadCloser, int64, error) {
	if repo == "" {
		return nil, 0, ErrArchivedObjectLost
	}
	return f(ctx, digest)
}

type delayedBody struct {
	ctx    context.Context
	reader io.Reader
	delay  time.Duration
}

func (b *delayedBody) Read(p []byte) (int, error) {
	timer := time.NewTimer(b.delay)
	defer timer.Stop()
	select {
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	case <-timer.C:
		return b.reader.Read(p)
	}
}

func (b *delayedBody) Close() error { return nil }

type sourceReaderFunc struct {
	*historyTestReader
	getSource func(context.Context, int64, string, int64) (SourceReference, error)
}

func (s *sourceReaderFunc) GetVersionSource(ctx context.Context, id int64, prefix string, historyID int64) (SourceReference, error) {
	return s.getSource(ctx, id, prefix, historyID)
}

// GetVersion 不可用于文件下载；完整清单查询仅服务版本详情。
func (s *sourceReaderFunc) GetVersion(context.Context, int64, string, int64) (api.ProjectVersionDetailResponse, error) {
	return api.ProjectVersionDetailResponse{}, errors.New("file download loaded the full manifest")
}

func TestDownloadOutlivesQueryAndServerWriteTimeout(t *testing.T) {
	base, _ := historyFixture(t)
	data := bytes.Repeat([]byte("original bytes\n"), 8192)
	base.snapshot.Source.ByteSize = int64(len(data))
	base.snapshot.Detail.Version.ByteSize = int64(len(data))
	const queryTimeout = 30 * time.Millisecond
	const writeTimeout = 60 * time.Millisecond
	reader := &sourceReaderFunc{historyTestReader: base, getSource: func(ctx context.Context, id int64, prefix string, historyID int64) (SourceReference, error) {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > queryTimeout {
			return SourceReference{}, errors.New("source lookup has no query deadline")
		}
		return base.GetVersionSource(ctx, id, prefix, 0)
	}}
	blobs := objectReaderFunc(func(ctx context.Context, _ string) (io.ReadCloser, int64, error) {
		if _, ok := ctx.Deadline(); ok {
			return nil, 0, errors.New("query deadline leaked into file stream")
		}
		return &delayedBody{ctx: ctx, reader: bytes.NewReader(data), delay: 40 * time.Millisecond}, int64(len(data)), nil
	})
	h, err := testHandler(reader, false, testBlobReader(blobs), func(s *server) { s.queryTimeout = queryTimeout; s.streamIdleTimeout = time.Second })
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewUnstartedServer(h)
	srv.Config.WriteTimeout = writeTimeout
	srv.Start()
	defer srv.Close()
	client := srv.Client()
	client.Timeout = 5 * time.Second
	started := time.Now()
	response, err := client.Get(srv.URL + "/api/v1/projects/100/versions/" + base.snapshot.Detail.Version.VersionID + "/raw")
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	got, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != 200 || !bytes.Equal(data, got) {
		t.Fatalf("slow download failed: status=%d size=%d error=%v", response.StatusCode, len(got), err)
	}
	if time.Since(started) <= writeTimeout {
		t.Fatal("test did not outlive the original server write deadline")
	}
	if response.Header.Get("Cache-Control") != "private, no-cache" {
		t.Fatal("successful raw response must allow private revalidation")
	}
}

func TestFileLookupTimeoutAndClientCancellation(t *testing.T) {
	base, _ := historyFixture(t)
	reader := &sourceReaderFunc{historyTestReader: base, getSource: func(ctx context.Context, _ int64, _ string, _ int64) (SourceReference, error) {
		<-ctx.Done()
		return SourceReference{}, ctx.Err()
	}}
	h, _ := testHandler(reader, false, func(s *server) { s.queryTimeout = 20 * time.Millisecond })
	assertError(t, request(t, h, "GET", "/api/v1/projects/100/versions/"+base.snapshot.Detail.Version.VersionID+"/raw"), 503, "SERVICE_UNAVAILABLE")
	entered := make(chan struct{})
	cancelled := make(chan struct{})
	blobs := objectReaderFunc(func(ctx context.Context, _ string) (io.ReadCloser, int64, error) {
		close(entered)
		<-ctx.Done()
		close(cancelled)
		return nil, 0, ctx.Err()
	})
	h, _ = testHandler(base, false, testBlobReader(blobs))
	srv := httptest.NewServer(h)
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/api/v1/projects/100/versions/"+base.snapshot.Detail.Version.VersionID+"/raw", nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		response, _ := srv.Client().Do(r)
		if response != nil {
			_ = response.Body.Close()
		}
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("Storage was not called")
	}
	cancel()
	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("client disconnect did not cancel Storage")
	}
	<-done
}

func TestFileIdleTimeout(t *testing.T) {
	reader, _ := historyFixture(t)
	data := bytes.Repeat([]byte("x"), 1024)
	reader.snapshot.Source.ByteSize = int64(len(data))
	reader.snapshot.Detail.Version.ByteSize = int64(len(data))
	blobs := objectReaderFunc(func(ctx context.Context, _ string) (io.ReadCloser, int64, error) {
		return &delayedBody{ctx: ctx, reader: bytes.NewReader(data), delay: time.Second}, int64(len(data)), nil
	})
	h, _ := testHandler(reader, false, testBlobReader(blobs), func(s *server) { s.streamIdleTimeout = 20 * time.Millisecond })
	w := request(t, h, "GET", "/api/v1/projects/100/versions/"+reader.snapshot.Detail.Version.VersionID+"/raw")
	assertError(t, w, 503, "SERVICE_UNAVAILABLE")
	if w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("ETag") != "" {
		t.Fatal("failed downloads must not retain successful cache metadata")
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) { clear(p); return len(p), nil }

func TestSlowClientWriteTimeout(t *testing.T) {
	reader, _ := historyFixture(t)
	const size = 64 << 20
	reader.snapshot.Source.ByteSize = size
	reader.snapshot.Detail.Version.ByteSize = size
	blobs := objectReaderFunc(func(context.Context, string) (io.ReadCloser, int64, error) {
		return io.NopCloser(io.LimitReader(zeroReader{}, size)), size, nil
	})
	h, _ := testHandler(reader, false, testBlobReader(blobs), func(s *server) { s.streamIdleTimeout = 50 * time.Millisecond })
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { defer close(done); h.ServeHTTP(w, r) }))
	defer srv.Close()
	conn, err := net.DialTimeout("tcp", srv.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if tcp, ok := conn.(*net.TCPConn); ok {
		if err := tcp.SetReadBuffer(1024); err != nil {
			t.Fatal(err)
		}
	}
	if err := conn.SetWriteDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintf(conn, "GET /api/v1/projects/100/versions/%s/raw HTTP/1.1\r\nHost: localhost\r\n\r\n", reader.snapshot.Detail.Version.VersionID); err != nil {
		t.Fatal(err)
	}
	// 客户端始终不读取正文，写入期限必须终止被阻塞的网络传输。
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("stalled client kept the download handler blocked")
	}
}

func TestFileRequestsUseNarrowLookupsAndPrivateCaching(t *testing.T) {
	base, blobs := historyFixture(t)
	reader := &sourceReaderFunc{historyTestReader: base, getSource: base.GetVersionSource}
	h, _ := testHandler(reader, false, testBlobReader(blobs))
	root := "/api/v1/projects/100/versions/" + base.snapshot.Detail.Version.VersionID
	for _, route := range []string{root + "/raw", root + "/assets/" + base.snapshot.Detail.Assets[0].MD5Ext, "/api/v1/projects/100/thumbnail"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", route, nil))
		if w.Code != 200 || w.Header().Get("Cache-Control") != "private, no-cache" {
			t.Fatalf("file response failed: %d %v", w.Code, w.Header())
		}
	}
	before := len(blobs.opened)
	r := httptest.NewRequest("GET", root+"/raw", nil)
	r.Header.Set("If-None-Match", `"`+base.snapshot.Detail.Version.VersionID+`"`)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 304 || w.Header().Get("Cache-Control") != "private, no-cache" || len(blobs.opened) != before {
		t.Fatal("304 must use the narrow query and preserve private cache validation")
	}
	assertError(t, request(t, h, "GET", root), 500, "INTERNAL_ERROR")
	if w := request(t, h, "GET", "/api/v1/projects/100"); w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("business JSON cache policy changed")
	}
	if w := request(t, fixtureHandler(t), "GET", "/health/ready"); w.Code != 200 {
		t.Fatal("fixture readiness should only check its installed basic reader")
	}
	if w := request(t, fixtureHandler(t), "GET", "/api/v1/projects/100/versions"); !strings.Contains(w.Body.String(), "SERVICE_UNAVAILABLE") {
		t.Fatal("fixture history routes remain registered with 503")
	}
}

func TestArchiveOpenIdleTimeout(t *testing.T) {
	reader, _ := testExportReader(t)
	blobs := objectReaderFunc(func(ctx context.Context, _ string) (io.ReadCloser, int64, error) {
		<-ctx.Done()
		return nil, 0, ctx.Err()
	})
	h, err := testHandler(reader, false, testBlobReader(blobs), func(s *server) { s.streamIdleTimeout = 10 * time.Millisecond })
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{
		"/api/v1/projects/100/versions/" + reader.snapshot.Detail.Version.VersionID + "/raw",
		"/api/v1/projects/1000/versions/" + reader.plan.Manifest.VersionID + "/export",
	} {
		assertError(t, request(t, h, "GET", path), 503, "SERVICE_UNAVAILABLE")
	}
}
