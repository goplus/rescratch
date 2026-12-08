package webarchive_test

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/goplus/rescratch/internal/web/http"
	"github.com/goplus/rescratch/internal/web/query"
)

func privateClient(t *testing.T, objects *storage.Objects, repo string) archiveapi.RepositoryClient {
	t.Helper()
	handler, err := archivehttp.NewStorageHandler(objects, "private-test-token", []string{repo})
	if err != nil {
		t.Fatal(err)
	}
	private := httptest.NewTLSServer(handler)
	t.Cleanup(private.Close)
	return archiveapi.RepositoryClient{BaseURL: private.URL, Token: "private-test-token", Client: private.Client()}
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
	backend, err := blob.OpenLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(storage.NewSnapshots(db), backend)
	t.Cleanup(func() { _ = objects.Close() })
	if _, err := objects.Backfill(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"016_repository_file_reads.sql", "017_collection_plan_reason.sql", "018_commit_file_paths.sql"} {
		migration, err := os.ReadFile("../../../migrations/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.Exec(string(migration)); err != nil {
			t.Fatal(err)
		}
	}
	reader, err := query.New(db)
	if err != nil {
		t.Fatal(err)
	}
	h, err := web.NewHandler(web.Ports{ProjectReader: reader, Files: reader, Marker: reader, Exports: reader, Objects: privateClient(t, objects, "scratch-42")}, false)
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
	const repo, file = "scratch-100", "project.json"
	if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	backend, err := blob.OpenLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(snapshots, backend)
	t.Cleanup(func() { _ = objects.Close() })
	privateHandler, err := archivehttp.NewStorageHandler(objects, "private-test-token", []string{repo})
	if err != nil {
		t.Fatal(err)
	}
	private := httptest.NewTLSServer(privateHandler)
	t.Cleanup(private.Close)
	client := archiveapi.RepositoryClient{BaseURL: private.URL, Token: "private-test-token", Client: private.Client(), MaxObjectBytes: 1 << 20}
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
		Mode: archivebase.CommitModeMain, Files: []archive.File{{Path: file, SHA256: digest, Size: size}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO mirror.projects(project_id,repo_id,status_since,first_seen_at,last_observed_at) VALUES(100,$1,now(),now(),now())`, repo); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO mirror.project_versions(project_id,version_id,format,byte_size,project_blob_id,first_seen_at,repo_id,commit_id)
 SELECT 100,$1::text,'scratch3_json',$2,blob_id,now(),repo_id,$3 FROM mirror.repository_objects WHERE repo_id=$4 AND sha256=$1`, digest, size, commit.CommitID, repo); err != nil {
		t.Fatal(err)
	}
	reader, err := query.New(db)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := web.NewHandler(web.Ports{ProjectReader: reader, Files: reader, Marker: reader, Exports: reader, Objects: client}, false)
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
