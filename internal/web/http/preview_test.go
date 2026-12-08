package web

import (
	"bytes"
	"net/http/httptest"
	"strings"
	"testing"

	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/source/scratch"
)

func TestMP3PreviewHeaders(t *testing.T) {
	// 构造 MPEG Layer III 帧头样例；测试格式识别，不假装完成音频解码。
	frame := func(header []byte) []byte {
		data := make([]byte, 417)
		copy(data, header)
		return data
	}
	for _, tc := range []struct {
		name, ext string
		data      []byte
		inline    bool
	}{
		{name: "MPEG1 no ID3", ext: "mp3", data: frame([]byte{0xff, 0xfb, 0x90, 0x64}), inline: true},
		{name: "MPEG2 no ID3", ext: "mp3", data: frame([]byte{0xff, 0xf3, 0x80, 0x00}), inline: true},
		{name: "MPEG2.5 no ID3", ext: "mp3", data: frame([]byte{0xff, 0xe3, 0x80, 0x00}), inline: true},
		{name: "free bitrate", ext: "mp3", data: frame([]byte{0xff, 0xfb, 0x00, 0x00}), inline: true},
		{name: "ID3", ext: "mp3", data: append([]byte("ID3\x04\x00\x00\x00\x00\x00\x00"), frame([]byte{0xff, 0xfb, 0x90, 0x64})...), inline: true},
		{name: "reserved MPEG version", ext: "mp3", data: frame([]byte{0xff, 0xeb, 0x90, 0x00})},
		{name: "other layer", ext: "mp3", data: frame([]byte{0xff, 0xfd, 0x90, 0x00})},
		{name: "reserved bitrate", ext: "mp3", data: frame([]byte{0xff, 0xfb, 0xf0, 0x00})},
		{name: "reserved sampling", ext: "mp3", data: frame([]byte{0xff, 0xfb, 0x9c, 0x00})},
		{name: "reserved emphasis", ext: "mp3", data: frame([]byte{0xff, 0xfb, 0x90, 0x02})},
		{name: "truncated header", ext: "mp3", data: []byte{0xff, 0xfb, 0x90}},
		{name: "missing sync", ext: "mp3", data: frame([]byte{0xfe, 0xfb, 0x90, 0x00})},
		{name: "sync inside body", ext: "mp3", data: append([]byte{0}, frame([]byte{0xff, 0xfb, 0x90, 0x00})...)},
		{name: "wrong extension", ext: "png", data: frame([]byte{0xff, 0xfb, 0x90, 0x64})},
	} {
		t.Run(tc.name, func(t *testing.T) { assertAssetPreview(t, tc.ext, tc.data, tc.inline) })
	}
}

func TestSVGPreviewXMLValidation(t *testing.T) {
	for _, tc := range []struct {
		name, svg string
		inline    bool
	}{
		{name: "valid declaration", svg: `<?xml version="1.0"?><svg xmlns="http://www.w3.org/2000/svg" width="1"/>`, inline: true},
		{name: "valid UTF8 BOM", svg: "\xef\xbb\xbf" + `<?xml version="1.0"?><svg xmlns="http://www.w3.org/2000/svg"/>`, inline: true},
		{name: "same attribute on different elements", svg: `<svg xmlns="http://www.w3.org/2000/svg" width="1"><rect width="2"/></svg>`, inline: true},
		{name: "different attribute namespaces", svg: `<svg xmlns="http://www.w3.org/2000/svg" xmlns:a="urn:a" xmlns:b="urn:b" a:width="1" b:width="2"/>`, inline: true},
		{name: "root duplicate width", svg: `<svg xmlns="http://www.w3.org/2000/svg" width="1" width="2"/>`},
		{name: "nested duplicate width", svg: `<svg xmlns="http://www.w3.org/2000/svg"><rect width="1" width="2"/></svg>`},
		{name: "duplicate expanded attribute", svg: `<svg xmlns="http://www.w3.org/2000/svg" xmlns:a="urn:a" xmlns:b="urn:a" a:width="1" b:width="2"/>`},
		{name: "duplicate namespace declaration", svg: `<svg xmlns="http://www.w3.org/2000/svg" xmlns="http://www.w3.org/2000/svg"/>`},
		{name: "declaration after root", svg: `<svg xmlns="http://www.w3.org/2000/svg"/><?xml version="1.0"?>`},
		{name: "declaration inside root", svg: `<svg xmlns="http://www.w3.org/2000/svg"><?xml version="1.0"?></svg>`},
		{name: "repeated declaration", svg: `<?xml version="1.0"?><?xml version="1.0"?><svg xmlns="http://www.w3.org/2000/svg"/>`},
		{name: "whitespace before declaration", svg: ` <?xml version="1.0"?><svg xmlns="http://www.w3.org/2000/svg"/>`},
		{name: "comment before declaration", svg: `<!-- comment --><?xml version="1.0"?><svg xmlns="http://www.w3.org/2000/svg"/>`},
		{name: "DTD", svg: `<!DOCTYPE svg><svg xmlns="http://www.w3.org/2000/svg"/>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if validSVG([]byte(tc.svg)) != tc.inline {
				t.Fatal("XML validity does not match expected preview eligibility")
			}
			assertAssetPreview(t, "svg", []byte(tc.svg), tc.inline)
		})
	}
}

func assertAssetPreview(t *testing.T, ext string, data []byte, inline bool) {
	t.Helper()
	reader, blobs := historyFixture(t)
	name := strings.Repeat("d", 32) + "." + ext
	reader.snapshot.Detail.Assets = []api.VersionAssetResponse{{MD5Ext: name, Status: "ok"}}
	reader.snapshot.Files = map[string]FileReference{name: {RepoID: "scratch-100", SHA256: testDigest(data), ByteSize: int64(len(data)), VerificationStatus: "verified"}}
	blobs.data[testDigest(data)] = data
	preview, err := newHandler(testPorts(reader, blobs), false, true)
	if err != nil {
		t.Fatal(err)
	}
	download, err := testHandler(reader, false, testBlobReader(blobs))
	if err != nil {
		t.Fatal(err)
	}
	route := "/api/v1/projects/100/versions/" + reader.snapshot.Detail.Version.VersionID + "/assets/" + name
	w := httptest.NewRecorder()
	preview.ServeHTTP(w, httptest.NewRequest("GET", route, nil))
	wantDisposition, wantType := "attachment;", "application/octet-stream"
	if inline {
		wantDisposition, wantType = "inline;", scratch.AssetContentType(name)
	}
	if w.Code != 200 || w.Header().Get("Content-Type") != wantType || !strings.HasPrefix(w.Header().Get("Content-Disposition"), wantDisposition) || !bytes.Equal(w.Body.Bytes(), data) {
		t.Fatalf("preview response mismatch: code=%d headers=%v size=%d", w.Code, w.Header(), w.Body.Len())
	}
	if w.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("preview must disable sniffing")
	}
	if ext == "svg" && w.Header().Get("Content-Security-Policy") != "sandbox; default-src 'none'" {
		t.Fatal("SVG preview or fallback must preserve sandbox CSP")
	}
	w = httptest.NewRecorder()
	download.ServeHTTP(w, httptest.NewRequest("GET", route, nil))
	if w.Code != 200 || !strings.HasPrefix(w.Header().Get("Content-Disposition"), "attachment;") || !bytes.Equal(w.Body.Bytes(), data) {
		t.Fatal("API download must preserve original bytes as attachment")
	}
}
