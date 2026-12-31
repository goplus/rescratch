package web

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	api "github.com/goplus/rescratch/api/web"
	pack "github.com/goplus/rescratch/internal/web/export"
)

type exportTestReader struct {
	*historyTestReader
	plan pack.Plan
	err  error
}

func (s *exportTestReader) GetExportPlan(ctx context.Context, _ int64, _ string, _ int64) (pack.Plan, error) {
	if err := ctx.Err(); err != nil {
		return pack.Plan{}, err
	}
	return s.plan, s.err
}
func (s *exportTestReader) CheckExport(context.Context) error { return s.err }

func testExportReader(t *testing.T) (*exportTestReader, map[string][]byte) {
	t.Helper()
	base, _ := historyFixture(t)
	source := make([]byte, 128<<10)
	for i := 0; i < len(source); i += sha256.Size {
		h := sha256.Sum256([]byte(fmt.Sprint(i)))
		copy(source[i:], h[:])
	}
	hash := sha256.Sum256(source)
	meta := []byte(`{"id":1000}`)
	mh := sha256.Sum256(meta)
	return &exportTestReader{historyTestReader: base, plan: pack.Plan{
		Manifest: api.ExportManifest{LayoutVersion: 1, ProjectID: 1000, VersionID: hex.EncodeToString(hash[:]), Format: "scratch3_json", FirstObservedAt: base.events[0].ObservedAt, Assets: []string{}, MissingAssets: []api.MissingAssetResponse{}},
		Files: []pack.File{
			{Path: "project.json", HashAlgorithm: "sha256", ContentHash: hex.EncodeToString(hash[:]), RepoID: "scratch-1000", SHA256: testDigest(source), ByteSize: int64(len(source)), VerificationStatus: "verified"},
			{Path: "source/project.json", HashAlgorithm: "sha256", ContentHash: hex.EncodeToString(mh[:]), RepoID: "scratch-1000", SHA256: testDigest(meta), ByteSize: int64(len(meta)), VerificationStatus: "verified"},
		},
	}}, map[string][]byte{testDigest(source): source, testDigest(meta): meta}
}

func TestLimitBeforeExportPlan(t *testing.T) {
	reader, _ := testExportReader(t)
	reader.err = ErrProjectNotFound
	h, err := testHandler(reader, false)
	if err != nil {
		t.Fatal(err)
	}
	for range cap(exportSlots) {
		exportSlots <- struct{}{}
		defer func() { <-exportSlots }()
	}
	assertError(t, request(t, h, "GET", "/api/v1/projects/1000/versions/"+reader.plan.Manifest.VersionID+"/export"), 503, "SERVICE_UNAVAILABLE")
}

func TestExportHTTPFailureDoesNotFinishArchive(t *testing.T) {
	for _, kind := range []string{"first object lost", "later object lost", "later object checksum error", "later object wrong hash"} {
		t.Run(kind, func(t *testing.T) {
			reader, data := testExportReader(t)
			blobs := objectReaderFunc(func(_ context.Context, id string) (io.ReadCloser, int64, error) {
				if id == reader.plan.Files[0].SHA256 && kind == "first object lost" {
					return nil, 0, ErrArchivedObjectLost
				}
				if id == reader.plan.Files[1].SHA256 {
					switch kind {
					case "later object lost":
						return nil, 0, ErrArchivedObjectLost
					case "later object checksum error":
						return &terminalReader{data: data[id], err: errors.New("secret checksum error")}, int64(len(data[id])), nil
					case "later object wrong hash":
						return io.NopCloser(strings.NewReader(strings.Repeat("x", len(data[id])))), int64(len(data[id])), nil
					}
				}
				return io.NopCloser(bytes.NewReader(data[id])), int64(len(data[id])), nil
			})
			h, err := testHandler(reader, false, testBlobReader(blobs))
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(h)
			defer srv.Close()
			response, err := srv.Client().Get(srv.URL + "/api/v1/projects/1000/versions/" + reader.plan.Manifest.VersionID + "/export")
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			body, readErr := io.ReadAll(response.Body)
			if kind == "first object lost" {
				if response.StatusCode != 503 || !strings.Contains(string(body), "ARCHIVED_OBJECT_LOST") || response.Header.Get("ETag") != "" || response.Header.Get("Content-Disposition") != "" {
					t.Fatalf("initial failure must return clean 503: %d %s", response.StatusCode, body)
				}
				return
			}
			if response.StatusCode != 200 || readErr == nil {
				t.Fatalf("midstream failure was not visible to client: status=%d error=%v", response.StatusCode, readErr)
			}
			if _, err := zip.NewReader(bytes.NewReader(body), int64(len(body))); err == nil {
				t.Fatal("failed download has a complete ZIP central directory")
			}
		})
	}
}

func TestExportETagVariantsAndMissingDependencies(t *testing.T) {
	reader, data := testExportReader(t)
	archive, err := pack.Prepare(reader.plan)
	if err != nil {
		t.Fatal(err)
	}
	opened := 0
	blobs := objectReaderFunc(func(_ context.Context, id string) (io.ReadCloser, int64, error) {
		opened++
		return io.NopCloser(bytes.NewReader(data[id])), int64(len(data[id])), nil
	})
	h, err := testHandler(reader, false, testBlobReader(blobs))
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/projects/1000/versions/" + reader.plan.Manifest.VersionID + "/export"
	for _, tag := range []string{archive.ETag(), strings.TrimPrefix(archive.ETag(), "W/"), `"other", ` + archive.ETag(), "*"} {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("If-None-Match", tag)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 304 || w.Body.Len() != 0 || w.Header().Get("ETag") != archive.ETag() || opened != 0 {
			t.Fatalf("weak ETag comparison failed for %s: %d", tag, w.Code)
		}
	}
	for _, tag := range []string{`"other,*,label"`, `W/"other,*,label"`, `"*"`, `"other", *`} {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("If-None-Match", tag)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 || w.Header().Get("ETag") != archive.ETag() {
			t.Fatalf("nonmatching tag %s incorrectly returned %d", tag, w.Code)
		}
		if _, err := zip.NewReader(bytes.NewReader(w.Body.Bytes()), int64(w.Body.Len())); err != nil {
			t.Fatalf("nonmatching tag %s did not return a complete ZIP: %v", tag, err)
		}
	}
	withoutStorage, _ := testHandler(reader, false)
	r := httptest.NewRequest("GET", path, nil)
	r.Header.Set("If-None-Match", "*")
	w := httptest.NewRecorder()
	withoutStorage.ServeHTTP(w, r)
	assertError(t, w, 503, "SERVICE_UNAVAILABLE")
	assertError(t, request(t, fixtureHandler(t), "GET", path), 503, "SERVICE_UNAVAILABLE")
	content, _ := newHandler(testPorts(reader, blobs), false, true)
	assertError(t, request(t, content, "GET", path), 404, "ROUTE_NOT_FOUND")
}

func TestExportRejectsMismatchedProjectPlan(t *testing.T) {
	reader, data := testExportReader(t)
	reader.plan.Manifest.ProjectID = 999
	blobs := objectReaderFunc(func(_ context.Context, id string) (io.ReadCloser, int64, error) {
		return io.NopCloser(bytes.NewReader(data[id])), int64(len(data[id])), nil
	})
	h, _ := testHandler(reader, false, testBlobReader(blobs))
	assertError(t, request(t, h, "GET", "/api/v1/projects/1000/versions/"+reader.plan.Manifest.VersionID+"/export"), 503, "SERVICE_UNAVAILABLE")
}

func TestExportMissingReaderPrecedesIncompleteAndCacheChecks(t *testing.T) {
	reader, _ := testExportReader(t)
	name := strings.Repeat("d", 32) + ".svg"
	reader.plan.Manifest.Assets = []string{name}
	reader.plan.Manifest.MissingAssets = []api.MissingAssetResponse{{MD5Ext: name, Reason: "missing"}}
	h, err := testHandler(reader, false)
	if err != nil {
		t.Fatal(err)
	}
	route := "/api/v1/projects/1000/versions/" + reader.plan.Manifest.VersionID + "/export"
	for _, suffix := range []string{"", "?allowIncomplete=true"} {
		for _, tag := range []string{"", "*"} {
			r := httptest.NewRequest("GET", route+suffix, nil)
			if tag != "" {
				r.Header.Set("If-None-Match", tag)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			assertError(t, w, 503, "SERVICE_UNAVAILABLE")
			if w.Header().Get("ETag") != "" || w.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("unavailable export must not advertise a usable cache")
			}
		}
	}
}

func TestExportRejectsMismatchedVersionPlan(t *testing.T) {
	reader, data := testExportReader(t)
	opened := false
	blobs := objectReaderFunc(func(_ context.Context, id string) (io.ReadCloser, int64, error) {
		opened = true
		return io.NopCloser(bytes.NewReader(data[id])), int64(len(data[id])), nil
	})
	h, err := testHandler(reader, false, testBlobReader(blobs))
	if err != nil {
		t.Fatal(err)
	}
	assertError(t, request(t, h, "GET", "/api/v1/projects/1000/versions/"+strings.Repeat("f", 64)+"/export"), 503, "SERVICE_UNAVAILABLE")
	if opened {
		t.Fatal("mismatched source identity reached object storage")
	}
}

func TestNativeExportHTTP(t *testing.T) {
	reader, data := testExportReader(t)
	source := []byte(`{"targets":[{"isStage":true,"costumes":[],"sounds":[]}]}`)
	id := testDigest(source)
	data[id] = source
	reader.plan.Manifest.VersionID = id
	f := &reader.plan.Files[0]
	f.SHA256 = id
	f.ContentHash = id
	f.ByteSize = int64(len(source))
	opened := 0
	blobs := objectReaderFunc(func(_ context.Context, id string) (io.ReadCloser, int64, error) {
		opened++
		return io.NopCloser(bytes.NewReader(data[id])), int64(len(data[id])), nil
	})
	h, err := testHandler(reader, false, testBlobReader(blobs))
	if err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/projects/1000/versions/" + id + "/export"
	archive, err := pack.Prepare(reader.plan)
	if err != nil {
		t.Fatal(err)
	}
	get := func(tag string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", path+"?format=scratch", nil)
		r.Header.Set("If-None-Match", tag)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	w := get(archive.ETag())
	tag := w.Header().Get("ETag")
	if w.Code != 200 || tag == "" || tag == archive.ETag() || !strings.Contains(w.Header().Get("Content-Disposition"), id[:12]+".sb3") || opened != 1 {
		t.Fatalf("native response: %d %v, opened %d", w.Code, w.Header(), opened)
	}
	if cached := get(tag); cached.Code != 304 || opened != 1 {
		t.Fatal("cache hit opened objects")
	}
	assertError(t, request(t, h, "GET", path+"?format=scratch&allowIncomplete=true"), 400, "INVALID_ARGUMENT")
	reader.plan.Manifest.Format = "scratch2_json"
	assertError(t, get(""), 422, "PROJECT_CONVERSION_FAILED")
	reader.plan.Manifest.Format = "unknown"
	f.Path = "project.bin"
	assertError(t, get(""), 422, "UNSUPPORTED_PROJECT_FORMAT")
	reader.plan.Manifest.Format = "scratch3_json"
	f.Path = "project.json"
	name := strings.Repeat("b", 32) + ".svg"
	reader.plan.Manifest.Assets = []string{name}
	reader.plan.Manifest.MissingAssets = []api.MissingAssetResponse{{MD5Ext: name, Reason: "missing"}}
	response := get("*")
	if !strings.Contains(response.Body.String(), name) {
		t.Fatalf("missing asset not identified: %s", response.Body)
	}
	assertError(t, response, 409, "VERSION_INCOMPLETE")
}
