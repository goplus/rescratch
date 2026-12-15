package web

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	api "github.com/goplus/rescratch/api/web"
)

type historyTestReader struct {
	ProjectReader
	events       []api.VersionHistoryItemResponse
	snapshot     testVersionSnapshot
	revision     Revision
	thumbnailRef FileReference
	err          error
}

// testVersionSnapshot 仅为测试中的业务数据和对象读取器组织样例。
type testVersionSnapshot struct {
	Detail api.ProjectVersionDetailResponse
	Source *FileReference
	Files  map[string]FileReference
}

func (s *historyTestReader) CheckHistory(context.Context) error { return s.err }
func (s *historyTestReader) ListProjectVersions(_ context.Context, id int64, f HistoryFilter) ([]HistoryItem, error) {
	if s.err != nil {
		return nil, s.err
	}
	if id != 100 {
		return nil, ErrProjectNotFound
	}
	items := []HistoryItem{}
	for _, event := range s.events {
		if f.BeforeObservationID > 0 && (event.ObservedAt.After(f.BeforeAt) || event.ObservedAt.Equal(f.BeforeAt) && event.HistoryID >= f.BeforeObservationID) {
			continue
		}
		if f.Date != "" && event.ObservedAt.UTC().Format("2006-01-02") != f.Date {
			continue
		}
		items = append(items, HistoryItem{VersionHistoryItemResponse: event, ObservationID: event.HistoryID})
		if len(items) == f.Limit {
			break
		}
	}
	return items, nil
}
func (s *historyTestReader) ResolveRevision(_ context.Context, id int64, rev Revision) (api.ResolveRevisionResponse, error) {
	s.revision = rev
	if s.err != nil {
		return api.ResolveRevisionResponse{}, s.err
	}
	return api.ResolveRevisionResponse{ProjectID: id, HistoryID: 30, VersionID: s.snapshot.Detail.Version.VersionID, ObservedAt: s.events[0].ObservedAt}, nil
}
func (s *historyTestReader) GetHistoryEvent(context.Context, int64, int64) (api.ProjectHistoryDetailResponse, error) {
	if s.err != nil {
		return api.ProjectHistoryDetailResponse{}, s.err
	}
	return api.ProjectHistoryDetailResponse{}, ErrHistoryNotFound
}
func (s *historyTestReader) GetVersion(_ context.Context, id int64, prefix string, historyID int64) (api.ProjectVersionDetailResponse, error) {
	if s.err != nil {
		return api.ProjectVersionDetailResponse{}, s.err
	}
	if id != 100 {
		return api.ProjectVersionDetailResponse{}, ErrProjectNotFound
	}
	if !strings.HasPrefix(s.snapshot.Detail.Version.VersionID, prefix) {
		return api.ProjectVersionDetailResponse{}, ErrVersionNotFound
	}
	return s.snapshot.Detail, nil
}

func (s *historyTestReader) GetVersionSource(ctx context.Context, id int64, prefix string, historyID int64) (SourceReference, error) {
	snapshot, err := s.GetVersion(ctx, id, prefix, 0)
	if err != nil {
		return SourceReference{}, err
	}
	return SourceReference{VersionID: snapshot.Version.VersionID, Format: snapshot.Version.Format, ByteSize: snapshot.Version.ByteSize, File: s.snapshot.Source}, nil
}

func (s *historyTestReader) GetVersionAsset(ctx context.Context, id int64, prefix, name string, historyID int64) (FileReference, error) {
	snapshot, err := s.GetVersion(ctx, id, prefix, 0)
	if err != nil {
		return FileReference{}, err
	}
	for _, asset := range snapshot.Assets {
		if asset.MD5Ext == name && asset.Status == "ok" {
			ref, ok := s.snapshot.Files[name]
			if !ok {
				return FileReference{}, ErrArchivedObjectLost
			}
			return ref, nil
		}
	}
	return FileReference{}, ErrAssetNotFound
}
func (s *historyTestReader) GetThumbnail(_ context.Context, id int64, historyID *int64) (FileReference, error) {
	if s.err != nil {
		return FileReference{}, s.err
	}
	if historyID != nil && *historyID != 10 {
		return FileReference{}, ErrHistoryNotFound
	}
	if id != 100 {
		return FileReference{}, ErrProjectNotFound
	}
	return s.thumbnailRef, nil
}

type blobTestReader struct {
	data         map[string][]byte
	declaredSize int64
	opened       []string
	err          error
}

func testDigest(data []byte) string {
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}

func (b *blobTestReader) OpenObject(ctx context.Context, repo, id string) (io.ReadCloser, int64, error) {
	b.opened = append(b.opened, id)
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if b.err != nil {
		return nil, 0, b.err
	}
	data, ok := b.data[id]
	if !ok || repo != "scratch-100" {
		return nil, 0, ErrArchivedObjectLost
	}
	size := int64(len(data))
	if b.declaredSize != 0 {
		size = b.declaredSize
	}
	return io.NopCloser(bytes.NewReader(data)), size, nil
}

func historyFixture(t *testing.T) (*historyTestReader, *blobTestReader) {
	t.Helper()
	base, err := LoadFixture("../../../testdata/web/projects.json")
	if err != nil {
		t.Fatal(err)
	}
	raw := []byte("{ \n \"targets\": [], \"meta\": {} }\n")
	digest := sha256.Sum256(raw)
	hash := hex.EncodeToString(digest[:])
	svg := []byte(`<svg xmlns="http://www.w3.org/2000/svg"><path d="M0 0"/></svg>`)
	name := strings.Repeat("c", 32) + ".svg"
	at := time.Date(2026, 12, 2, 2, 0, 0, 0, time.UTC)
	reader := &historyTestReader{ProjectReader: base, events: []api.VersionHistoryItemResponse{
		{HistoryID: 30, VersionID: hash, ObservedAt: at, Reason: "content_reverted", ObservedComplete: new(true)},
		{HistoryID: 20, VersionID: strings.Repeat("b", 64), ObservedAt: at.Add(-time.Hour), Reason: "content_changed"},
		{HistoryID: 10, VersionID: hash, ObservedAt: at.Add(-2 * time.Hour), Reason: "first_seen"},
	}, snapshot: testVersionSnapshot{Detail: api.ProjectVersionDetailResponse{ProjectID: 100,
		Version: api.ProjectVersionResponse{VersionID: hash, Format: "scratch3_json", ByteSize: int64(len(raw)), FirstObservedAt: at, AssetCount: 1, Complete: true},
		Assets:  []api.VersionAssetResponse{{MD5Ext: name, Status: "ok"}}, MissingAssets: []api.MissingAssetResponse{}},
		Source: &FileReference{RepoID: "scratch-100", SHA256: hash, ByteSize: int64(len(raw)), VerificationStatus: "verified"},
		Files:  map[string]FileReference{name: {RepoID: "scratch-100", SHA256: testDigest(svg), ByteSize: int64(len(svg)), VerificationStatus: "verified"}},
	}}
	png := append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, 16)...)
	reader.thumbnailRef = FileReference{RepoID: "scratch-100", SHA256: testDigest(png), ByteSize: int64(len(png)), VerificationStatus: "verified"}
	return reader, &blobTestReader{data: map[string][]byte{hash: raw, testDigest(svg): svg, testDigest(png): png}}
}

func TestHistoryHTTPPaginationAndValidation(t *testing.T) {
	reader, blobs := historyFixture(t)
	h, err := testHandler(reader, false, testBlobReader(blobs))
	if err != nil {
		t.Fatal(err)
	}
	w := request(t, h, "GET", "/api/v1/projects/100/versions?date=2026-12-02&limit=1")
	var first api.ListProjectVersionsResponse
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &first) != nil || len(first.Items) != 1 || first.Items[0].HistoryID != 30 || first.NextMarker == "" {
		t.Fatalf("unexpected first page: %s", w.Body.String())
	}
	w = request(t, h, "GET", "/api/v1/projects/100/versions?date=2026-12-02&limit=2&marker="+first.NextMarker)
	var next api.ListProjectVersionsResponse
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &next) != nil || len(next.Items) != 2 || next.Items[0].HistoryID != 20 || next.Items[1].HistoryID != 10 || next.NextMarker != "" {
		t.Fatalf("unexpected history continuation: %s", w.Body.String())
	}
	assertError(t, request(t, h, "GET", "/api/v1/projects/200/versions?date=2026-12-02&marker="+first.NextMarker), 400, "INVALID_MARKER")
	assertError(t, request(t, h, "GET", "/api/v1/projects/100/versions?marker="+first.NextMarker), 400, "INVALID_MARKER")
	for _, suffix := range []string{"date=", "date=2026-02-30", "date=2026-1-01", "limit=0", "limit=201", "limit=", "limit=+1", "date=2026-12-02&date=2026-12-02", "unknown=1"} {
		assertError(t, request(t, h, "GET", "/api/v1/projects/100/versions?"+suffix), 400, "INVALID_ARGUMENT")
	}
	assertError(t, request(t, h, "GET", "/api/v1/projects/100/versions?marker=e30"), 400, "INVALID_MARKER")
	oldMarker := base64.RawURLEncoding.EncodeToString([]byte(`{"v":1,"projectId":100,"date":"","beforeAt":"2026-12-02T02:00:00Z","beforeId":30}`))
	assertError(t, request(t, h, "GET", "/api/v1/projects/100/versions?marker="+oldMarker), 400, "INVALID_MARKER")
	assertError(t, request(t, h, "GET", "/api/v1/projects/999/versions"), 404, "PROJECT_NOT_FOUND")
	w = request(t, h, "GET", "/api/v1/projects/100/versions?date=2026-12-03")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"items":[]`) {
		t.Fatal("empty history must be an array")
	}
	for _, rev := range []string{"@{2026-12-02}", "~-1", "~+1", "~9223372036854775808", "@ABCDEF00", "@abcdefg0", "1", "@"} {
		assertError(t, request(t, h, "GET", "/api/v1/projects/100/resolve?rev="+url.QueryEscape(rev)), 400, "INVALID_REVISION")
	}
	w = request(t, h, "GET", "/api/v1/projects/100/resolve?rev="+url.QueryEscape("@{2026-12-02T08:00:00+08:00}"))
	if w.Code != 200 || reader.revision.At == nil || !reader.revision.At.Equal(time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC)) {
		t.Fatal("revision timestamp must preserve the instant and normalize UTC")
	}
	assertError(t, request(t, h, "GET", "/api/v1/projects/100/history/+10"), 400, "INVALID_ARGUMENT")
	assertError(t, request(t, h, "GET", "/api/v1/projects/100/history/10"), 404, "HISTORY_NOT_FOUND")
	assertError(t, request(t, h, "GET", "/api/v1/projects/100/thumbnail?historyId="), 400, "INVALID_ARGUMENT")
}

func TestRawUnverifiedObject(t *testing.T) {
	reader, blobs := historyFixture(t)
	blobs.err = archiveapi.ErrUnavailable
	h, err := testHandler(reader, false, testBlobReader(blobs))
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/projects/100/versions/" + reader.snapshot.Detail.Version.VersionID + "/raw"
	assertError(t, request(t, h, "GET", path), 503, "SERVICE_UNAVAILABLE")
}

func TestArchiveDownloadErrorStatus(t *testing.T) {
	reader, _ := historyFixture(t)
	route := "/api/v1/projects/100/versions/" + reader.snapshot.Detail.Version.VersionID + "/raw"
	for _, tc := range []struct {
		status, want int
		code         string
	}{
		{http.StatusServiceUnavailable, 503, "SERVICE_UNAVAILABLE"},
		{http.StatusInternalServerError, 500, "INTERNAL_ERROR"},
		{http.StatusNotFound, 503, "SERVICE_UNAVAILABLE"},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			archive := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, `{"code":"diagnostic","message":"private reason"}`)
			}))
			t.Cleanup(archive.Close)
			objects := archiveapi.RepositoryClient{BaseURL: archive.URL, Token: "reader", Client: archive.Client()}
			h, err := testHandler(reader, false, testBlobReader(objects))
			if err != nil {
				t.Fatal(err)
			}
			response := request(t, h, "GET", route)
			assertError(t, response, tc.want, tc.code)
			if strings.Contains(response.Body.String(), "private reason") {
				t.Fatal("archive diagnostic leaked")
			}
		})
	}
}

func TestArchiveRawAndAssetHTTP(t *testing.T) {
	reader, blobs := historyFixture(t)
	h, _ := testHandler(reader, false, testBlobReader(blobs))
	version := reader.snapshot.Detail.Version.VersionID
	base := "/api/v1/projects/100/versions/" + version
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", base+"/raw", nil))
	if w.Code != 200 || !bytes.Equal(w.Body.Bytes(), blobs.data[reader.snapshot.Source.SHA256]) || w.Header().Get("ETag") != `"`+version+`"` || !strings.HasPrefix(w.Header().Get("Content-Disposition"), "attachment;") {
		t.Fatalf("raw bytes or headers changed: %d %v", w.Code, w.Header())
	}
	for _, tag := range []string{`"` + version + `"`, `W/"` + version + `"`, `"other", "` + version + `"`, "*"} {
		r := httptest.NewRequest("GET", base+"/raw", nil)
		r.Header.Set("If-None-Match", tag)
		before := len(blobs.opened)
		w = httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 304 || w.Body.Len() != 0 || len(blobs.opened) != before {
			t.Fatal("matching ETag must avoid reading object bytes")
		}
	}
	name := reader.snapshot.Detail.Assets[0].MD5Ext
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", base+"/assets/"+name, nil))
	if w.Code != 200 || !bytes.Equal(w.Body.Bytes(), blobs.data[reader.snapshot.Files[name].SHA256]) || w.Header().Get("Content-Security-Policy") != "sandbox; default-src 'none'" {
		t.Fatal("SVG download or CSP is incorrect")
	}
	before := len(blobs.opened)
	assertError(t, request(t, h, "GET", base+"/assets/"+strings.Repeat("d", 32)+".png"), 404, "ASSET_NOT_FOUND")
	if len(blobs.opened) != before {
		t.Fatal("unreferenced assets must not reach Storage")
	}
	assertError(t, request(t, h, "GET", base+"/assets/"+strings.Repeat("d", 32)+".png.exe?token=x"), 400, "INVALID_ARGUMENT")
	blobs.err = ErrArchivedObjectLost
	w = request(t, h, "GET", base+"/raw")
	assertError(t, w, 503, "SERVICE_UNAVAILABLE")
	if !strings.Contains(w.Body.String(), "ARCHIVED_OBJECT_LOST") {
		t.Fatal("lost archived objects need an explicit reason")
	}
	blobs.err = errors.New("secret Kodo credentials")
	w = request(t, h, "GET", base+"/raw")
	assertError(t, w, 500, "INTERNAL_ERROR")
	if strings.Contains(w.Body.String(), "secret") {
		t.Fatal("Storage failure leaked")
	}
}

func TestIndependentContentHandler(t *testing.T) {
	reader, blobs := historyFixture(t)
	h, _ := newHandler(testPorts(reader, blobs), false, true)
	assertError(t, request(t, h, "GET", "/api/v1/projects/100"), 404, "ROUTE_NOT_FOUND")
	assertError(t, request(t, h, "GET", "/health/live"), 404, "ROUTE_NOT_FOUND")
	for _, route := range []string{"/api/v1/projects/100/thumbnail", "/api/v1/projects/100/versions/" + reader.snapshot.Detail.Version.VersionID + "/assets/" + reader.snapshot.Detail.Assets[0].MD5Ext} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", route, nil))
		if w.Code != 200 || !strings.HasPrefix(w.Header().Get("Content-Disposition"), "inline;") || w.Header().Get("Set-Cookie") != "" {
			t.Fatalf("content preview failed: %d %v", w.Code, w.Header())
		}
	}
	for _, svg := range []string{`<!DOCTYPE svg><svg xmlns="http://www.w3.org/2000/svg"/>`, `<svg/>`, `<html/>`, `<svg xmlns="http://www.w3.org/2000/svg"/><svg xmlns="http://www.w3.org/2000/svg"/>`} {
		if validSVG([]byte(svg)) {
			t.Fatalf("unsafe SVG accepted: %s", svg)
		}
	}
	reader.thumbnailRef = FileReference{RepoID: "scratch-100", SHA256: testDigest([]byte("<html></html>")), ByteSize: 13, VerificationStatus: "verified"}
	blobs.data[reader.thumbnailRef.SHA256] = []byte("<html></html>")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/projects/100/thumbnail", nil))
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/octet-stream" || !strings.HasPrefix(w.Header().Get("Content-Disposition"), "attachment;") {
		t.Fatal("unsafe thumbnails must download as binary")
	}
}

func TestThumbnailAttachments(t *testing.T) {
	for _, data := range [][]byte{
		[]byte(`<svg xmlns="http://www.w3.org/2000/svg" onload="alert(1)"><script>alert(1)</script></svg>`),
		[]byte("BM\x00\x00\x00\x00"),
	} {
		for _, preview := range []bool{false, true} {
			reader, blobs := historyFixture(t)
			reader.thumbnailRef = FileReference{RepoID: "scratch-100", SHA256: testDigest(data), ByteSize: int64(len(data)), VerificationStatus: "verified"}
			blobs.data[reader.thumbnailRef.SHA256] = data
			h, err := newHandler(testPorts(reader, blobs), false, preview)
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/projects/100/thumbnail", nil))
			if w.Code != 200 || w.Header().Get("Content-Type") != "application/octet-stream" ||
				!strings.HasPrefix(w.Header().Get("Content-Disposition"), "attachment;") ||
				w.Header().Get("X-Content-Type-Options") != "nosniff" || !bytes.Equal(w.Body.Bytes(), data) {
				t.Fatalf("thumbnail preview=%v: %d %v", preview, w.Code, w.Header())
			}
		}
	}
}

func TestArchiveUsesPinnedObjectAndAbortsTruncation(t *testing.T) {
	reader, blobs := historyFixture(t)
	data := bytes.Repeat([]byte("x"), 1024)
	blobs.data[reader.snapshot.Source.SHA256] = data
	blobs.declaredSize = 2048
	reader.snapshot.Source.ByteSize = 2048
	reader.snapshot.Detail.Version.ByteSize = 2048
	h, _ := testHandler(reader, false, testBlobReader(blobs))
	defer func() {
		if v := recover(); v != http.ErrAbortHandler {
			t.Fatalf("truncated stream must abort, got %v", v)
		}
		if len(blobs.opened) != 1 || blobs.opened[0] != reader.snapshot.Source.SHA256 {
			t.Fatal("download must stay on the pinned object")
		}
	}()
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/api/v1/projects/100/versions/"+reader.snapshot.Detail.Version.VersionID+"/raw", nil))
}

func TestStageTwoUnavailableAndMethods(t *testing.T) {
	reader, blobs := historyFixture(t)
	h, _ := testHandler(reader, false, testBlobReader(blobs))
	reader.err = ErrStorageUnavailable
	version := reader.snapshot.Detail.Version.VersionID
	for _, route := range []string{"versions", "resolve", "history/10", "versions/" + version, "versions/" + version + "/raw", "versions/" + version + "/assets/" + strings.Repeat("c", 32) + ".svg", "thumbnail"} {
		assertError(t, request(t, h, "GET", "/api/v1/projects/100/"+route), 503, "SERVICE_UNAVAILABLE")
		assertError(t, request(t, h, "POST", "/api/v1/projects/100/"+route), 405, "METHOD_NOT_ALLOWED")
	}
	assertError(t, request(t, h, "GET", "/health/ready"), 503, "SERVICE_UNAVAILABLE")
	assertError(t, request(t, fixtureHandler(t), "GET", "/api/v1/projects/100/versions"), 503, "SERVICE_UNAVAILABLE")
}
