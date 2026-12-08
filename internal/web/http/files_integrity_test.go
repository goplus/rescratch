package web

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	api "github.com/goplus/rescratch/api/web"
)

func TestRawConditionalRequestRequiresBlobReader(t *testing.T) {
	reader, _ := historyFixture(t)
	h, err := testHandler(reader, false)
	if err != nil {
		t.Fatal(err)
	}
	version := reader.snapshot.Detail.Version.VersionID
	for _, tag := range []string{"", "*", `"` + version + `"`, `W/"` + version + `"`} {
		r := httptest.NewRequest("GET", "/api/v1/projects/100/versions/"+version+"/raw", nil)
		if tag != "" {
			r.Header.Set("If-None-Match", tag)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assertError(t, w, 503, "SERVICE_UNAVAILABLE")
		if w.Header().Get("ETag") != "" || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatal("unavailable downloads must not advertise successful revalidation")
		}
	}
}

// terminalReader 模拟在最后一段或随后一次 Read 才报告完整性错误的存储流。
type terminalReader struct {
	data     []byte
	err      error
	deferred bool
}

func (r *terminalReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 && !r.deferred {
		return n, r.err
	}
	return n, nil
}

func (*terminalReader) Close() error { return nil }

func TestFileTerminalReadValidation(t *testing.T) {
	for _, size := range []int{0, 128, 512, 4096} {
		for _, tc := range []struct {
			name     string
			terminal error
			deferred bool
			success  bool
		}{
			{name: "data and checksum error", terminal: errors.New("internal checksum mismatch")},
			{name: "checksum error after full length", terminal: errors.New("internal checksum mismatch"), deferred: true},
			{name: "data and EOF", terminal: io.EOF, success: true},
			{name: "EOF after full length", terminal: io.EOF, deferred: true, success: true},
		} {
			t.Run(strconv.Itoa(size)+"/"+tc.name, func(t *testing.T) {
				for _, kind := range []string{"raw", "asset", "thumbnail", "SVG preview"} {
					t.Run(kind, func(t *testing.T) {
						reader, _ := historyFixture(t)
						data := bytes.Repeat([]byte("x"), size)
						if kind == "SVG preview" && size >= 128 {
							prefix, suffix := `<svg xmlns="http://www.w3.org/2000/svg">`, "</svg>"
							data = append([]byte(prefix), bytes.Repeat([]byte(" "), size-len(prefix)-len(suffix))...)
							data = append(data, []byte(suffix)...)
						}
						ref := FileReference{RepoID: "scratch-100", SHA256: testDigest(data), ByteSize: int64(len(data)), VerificationStatus: "verified"}
						reader.snapshot.Source = &ref
						reader.snapshot.Detail.Version.ByteSize = ref.ByteSize
						name := strings.Repeat("e", 32) + ".svg"
						reader.snapshot.Detail.Assets = []api.VersionAssetResponse{{MD5Ext: name, Status: "ok"}}
						reader.snapshot.Files = map[string]FileReference{name: ref}
						reader.thumbnailRef = ref
						blobs := objectReaderFunc(func(context.Context, string) (io.ReadCloser, int64, error) {
							return &terminalReader{data: data, err: tc.terminal, deferred: tc.deferred}, int64(len(data)), nil
						})
						h, err := testHandler(reader, false, testBlobReader(blobs))
						if kind == "SVG preview" {
							h, err = newHandler(testPorts(reader, blobs), false, true)
						}
						if err != nil {
							t.Fatal(err)
						}
						srv := httptest.NewServer(h)
						defer srv.Close()
						base := "/api/v1/projects/100/versions/" + reader.snapshot.Detail.Version.VersionID
						route := base + "/raw"
						if kind == "asset" || kind == "SVG preview" {
							route = base + "/assets/" + name
						}
						if kind == "thumbnail" {
							route = "/api/v1/projects/100/thumbnail"
						}
						response, err := srv.Client().Get(srv.URL + route)
						if err != nil {
							if tc.success {
								t.Fatalf("valid download failed: %v", err)
							}
							return // 在响应头到达前中断也属于明确下载失败。
						}
						defer response.Body.Close()
						body, readErr := io.ReadAll(response.Body)
						if tc.success {
							if response.StatusCode != 200 || readErr != nil || !bytes.Equal(body, data) {
								t.Fatalf("valid EOF download failed: status=%d size=%d err=%v", response.StatusCode, len(body), readErr)
							}
							return
						}
						if response.StatusCode == 200 {
							if readErr == nil || int64(len(body)) >= response.ContentLength {
								t.Fatalf("checksum error looked like a complete download: size=%d declared=%d error=%v", len(body), response.ContentLength, readErr)
							}
						} else if response.StatusCode != 503 || strings.Contains(string(body), "checksum") {
							t.Fatalf("early integrity failure must return sanitized 503: %d %s", response.StatusCode, body)
						}
					})
				}
			})
		}
	}
}
