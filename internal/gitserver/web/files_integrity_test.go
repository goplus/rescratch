package web

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"errors"
	"fmt"
	"github.com/goplus/rescratch/internal/archive"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	archiveclient "github.com/goplus/rescratch/api/archive/client"
	api "github.com/goplus/rescratch/api/web"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	"github.com/goplus/rescratch/internal/gitserver/catalog/read"
	"github.com/goplus/rescratch/internal/gitserver/storage"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestRawConditionalRequestRequiresBlobReader(t *testing.T) {
	reader, _ := historyFixture(t)
	h, err := NewHandler(reader, false)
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
						h, err := NewHandler(reader, false, WithBlobReader(blobs))
						if kind == "SVG preview" {
							h, err = NewContentHandler(reader, false, blobs)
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

func TestCorruptedLegacyDownloads(t *testing.T) {
	db := testpostgres.NewThrough(t, "../../../migrations", "015_collection_results_cursor.sql")
	// Both objects keep their declared length. Only digest verification can detect the damage.
	dir := t.TempDir()
	source := []byte(`{"targets":[]}`)
	asset := bytes.Repeat([]byte("abcdefgh"), 32<<10)
	version := fmt.Sprintf("%x", sha256.Sum256(source))
	md5sum := fmt.Sprintf("%x", md5.Sum(asset))
	name := md5sum + ".svg"
	addObject := func(key, kind, algo, digest string, raw []byte) int64 {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, key), raw, 0600); err != nil {
			t.Fatal(err)
		}
		var id int64
		if err := db.QueryRow(`INSERT INTO mirror.blobs(object_key,blob_kind,hash_algorithm,content_hash,byte_size,first_seen_at,last_seen_at)
   VALUES($1,$2,$3,$4,$5,now(),now()) RETURNING blob_id`, key, kind, algo, digest, len(raw)).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	srcID := addObject("source", "project", "sha256", version, source)
	assetID := addObject("asset", "asset", "md5", md5sum, asset)
	if _, err := db.Exec(`INSERT INTO mirror.projects(project_id,status_since,first_seen_at,last_observed_at) VALUES(42,now(),now(),now())`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO mirror.project_versions(project_id,version_id,format,byte_size,project_blob_id,first_seen_at,asset_count,complete)
 VALUES(42,$1,'scratch3_json',$2,$3,now(),1,true)`, version, len(source), srcID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO mirror.assets(md5ext,asset_id,data_format,blob_id,first_seen_at,last_seen_at) VALUES($1,$2,'svg',$3,now(),now())`, name, md5sum, assetID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO mirror.project_version_assets(project_id,version_id,md5ext,status,first_seen_at) VALUES(42,$1,$2,'ok',now())`, version, name); err != nil {
		t.Fatal(err)
	}
	objects, err := storage.OpenLocalObjects(storage.NewSnapshots(db), dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	if _, err := objects.Backfill(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	migration, err := os.ReadFile("../../../migrations/016_repository_file_reads.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(string(migration)); err != nil {
		t.Fatal(err)
	}
	reader, err := read.New(db)
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewHandler(reader, false, WithBlobReader(objects))
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	for _, tc := range []struct {
		key, route string
		raw        []byte
	}{{"source", "raw", source}, {"asset", "assets/" + name, asset}} {
		t.Run(tc.key, func(t *testing.T) {
			url := server.URL + "/api/v1/projects/42/versions/" + version + "/" + tc.route
			get := func() (int, []byte, error) {
				t.Helper()
				response, err := server.Client().Get(url)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				data, err := io.ReadAll(response.Body)
				return response.StatusCode, data, err
			}
			status, good, err := get()
			if status != 200 || err != nil || !bytes.Equal(good, tc.raw) {
				t.Fatalf("valid legacy file: status=%d bytes=%d err=%v", status, len(good), err)
			}
			damaged := bytes.Clone(tc.raw)
			damaged[len(damaged)-1] ^= 1
			if err := os.WriteFile(filepath.Join(dir, tc.key), damaged, 0600); err != nil {
				t.Fatal(err)
			}
			status, data, err := get()
			if tc.key == "source" {
				if status != 503 || err != nil || !bytes.Contains(data, []byte("SERVICE_UNAVAILABLE")) {
					t.Fatalf("pre-header failure: %d %q %v", status, data, err)
				}
			} else if status != 200 || !errors.Is(err, io.ErrUnexpectedEOF) || len(data) == 0 || len(data) >= len(tc.raw) {
				t.Fatalf("stream not interrupted: status=%d bytes=%d err=%v", status, len(data), err)
			}
			var verification string
			if err := db.QueryRow("SELECT verification_status FROM mirror.blobs WHERE object_key=$1", tc.key).Scan(&verification); err != nil || verification != "bad_hash" {
				t.Fatalf("legacy verification = %q, %v", verification, err)
			}
		})
	}
}

func TestCorruptedRepositoryDownloadCanBeRepaired(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	snapshots := storage.NewSnapshots(db)
	const repo, file = "integrity", "project.json"
	if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	objects, err := storage.OpenLocalObjects(snapshots, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	privateHandler, err := archivehttp.NewStorageHandler(objects, "private-test-token", []string{repo})
	if err != nil {
		t.Fatal(err)
	}
	private := httptest.NewTLSServer(privateHandler)
	t.Cleanup(private.Close)
	client := archiveclient.RepositoryClient{BaseURL: private.URL, Token: "private-test-token", Client: private.Client(), MaxObjectBytes: 1 << 20}
	raw := []byte(`{"targets":[],"padding":"` + strings.Repeat("x", 128<<10) + `"}`)
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	size := int64(len(raw))
	upload := func() {
		t.Helper()
		if err := client.Upload(ctx, repo, archiveapi.Object{SHA256: digest, Size: size}, "", bytes.NewReader(raw)); err != nil {
			t.Fatal(err)
		}
	}
	upload()
	commit, _, err := snapshots.Commit(ctx, repo, "first", storage.SnapshotRequest{
		Mode: archiveapi.CommitModeMain, Files: []archiveapi.RepositoryFile{{Path: file, SHA256: digest, Size: size}},
	})
	if err != nil {
		t.Fatal(err)
	}
	reader, _ := historyFixture(t)
	reader.snapshot.Detail.Version.VersionID = digest
	reader.snapshot.Detail.Version.ByteSize = size
	reader.snapshot.Source = &FileReference{RepoID: repo, CommitID: commit.CommitID, Path: file, ByteSize: size,
		VerificationStatus: "verified", SHA256: digest}
	handler, err := NewHandler(reader, false, WithBlobReader(objects))
	if err != nil {
		t.Fatal(err)
	}
	public := httptest.NewServer(handler)
	t.Cleanup(public.Close)
	download := func() (int, []byte, error) {
		t.Helper()
		resp, err := public.Client().Get(public.URL + "/api/v1/projects/100/versions/" + digest + "/raw")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		return resp.StatusCode, data, err
	}
	bad := bytes.Clone(raw)
	bad[len(bad)-2] ^= 1
	if err := os.WriteFile(filepath.Join(dir, "repository", digest[:2], digest), bad, 0600); err != nil {
		t.Fatal(err)
	}
	stale, _, err := objects.OpenFile(ctx, repo, commit.CommitID, file)
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Close()
	if status, data, err := download(); status != 200 || !errors.Is(err, io.ErrUnexpectedEOF) || len(data) >= len(raw) {
		t.Fatalf("damaged download: status=%d bytes=%d err=%v", status, len(data), err)
	} else {
		t.Logf("public download: status=%d delivered=%d/%d err=%v", status, len(data), len(raw), err)
	}
	if _, found, err := client.Check(ctx, repo, "sha256", digest); err != nil || found {
		t.Fatalf("object still available after mismatch: %v, %v", found, err)
	}
	checkStatus := func(want string) {
		t.Helper()
		var got string
		if err := db.QueryRow("SELECT verification_status FROM mirror.blobs WHERE content_hash=$1", digest).Scan(&got); err != nil || got != want {
			t.Fatalf("verification = %q, want %q (%v)", got, want, err)
		}
	}
	checkStatus("bad_hash")
	// 已知损坏时条件请求也不能返回 304，否则客户端会继续复用坏缓存。
	conditional := func() int {
		t.Helper()
		req := httptest.NewRequest("GET", public.URL+"/api/v1/projects/100/versions/"+digest+"/raw", nil)
		req.Header.Set("If-None-Match", `"`+digest+`"`)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code
	}
	if status := conditional(); status != 503 {
		t.Fatalf("conditional request on a damaged object returned %d", status)
	}
	upload()
	if _, err := io.Copy(io.Discard, stale); !errors.Is(err, archive.ErrObjectUnverified) {
		t.Fatalf("stale stream error: %v", err)
	}
	checkStatus("verified")
	if status, data, err := download(); status != 200 || err != nil || !bytes.Equal(data, raw) {
		t.Fatalf("repaired download: status=%d bytes=%d err=%v", status, len(data), err)
	}
	if status := conditional(); status != 304 {
		t.Fatalf("conditional request after repair returned %d", status)
	}
}
