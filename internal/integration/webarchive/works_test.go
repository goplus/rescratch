package webarchive_test

import (
	"archive/zip"
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/testpostgres"
	web "github.com/goplus/rescratch/internal/web/http"
	"github.com/goplus/rescratch/internal/web/query"
)

func TestWorkPublicFiles(t *testing.T) {
	reader, err := query.New(testpostgres.New(t, "../../../migrations"))
	if err != nil {
		t.Fatal(err)
	}
	asset := []byte("<svg/>")
	name := fmt.Sprintf("%x.svg", md5.Sum(asset))
	source := []byte(fmt.Sprintf(`{"targets":[{"costumes":[{"md5ext":%q}]}]}`, name))
	version := fmt.Sprintf("%x", sha256.Sum256(source))
	var missing, corrupt, expired atomic.Bool
	var reads, checks atomic.Int32
	objects := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("private token leaked")
		}
		switch r.URL.Path {
		case "/source":
			reads.Add(1)
			if corrupt.Load() {
				w.Write(bytes.Repeat([]byte("x"), len(source)))
				return
			}
			w.Write(source)
		case "/asset":
			w.Write(asset)
		default:
			t.Error(r.URL)
			w.WriteHeader(404)
		}
	}))
	defer objects.Close()
	previous := http.DefaultTransport
	http.DefaultTransport = objects.Client().Transport
	defer func() { http.DefaultTransport = previous }()
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer reader" {
			t.Error("missing reader token")
		}
		enc := json.NewEncoder(w)
		switch r.URL.Path {
		case api.WorksPath + "1/versions/" + version:
			enc.Encode(api.WorkFile{Uploaded: time.Unix(1, 0), Format: "scratch3_json", Size: int64(len(source)), URL: objects.URL + "/source"})
		case api.WorksPath + "1/files":
			checks.Add(1)
			files := map[string]api.WorkFile{}
			if !missing.Load() {
				path := "/asset"
				if expired.Swap(false) {
					path = "/expired?e=1"
				}
				files[name] = api.WorkFile{Size: int64(len(asset)), URL: objects.URL + path}
			}
			enc.Encode(files)
		default:
			t.Error(r.URL)
			w.WriteHeader(404)
		}
	}))
	defer service.Close()
	repo := api.RepositoryClient{BaseURL: service.URL, Client: service.Client(), Token: "reader"}
	reader.Client = api.WorkClient{RepositoryClient: repo}
	h, err := web.NewHandler(web.Ports{ProjectReader: reader, Files: reader, Exports: reader, Objects: repo}, false)
	if err != nil {
		t.Fatal(err)
	}
	get := func(path string, status int) []byte {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/projects/1/versions/"+version+path, nil))
		if w.Code != status || bytes.Contains(w.Body.Bytes(), []byte(objects.URL)) {
			t.Fatalf("%s: %d %.200s", path, w.Code, w.Body.Bytes())
		}
		return w.Body.Bytes()
	}
	if !bytes.Equal(get("/raw", 200), source) || !bytes.Equal(get("/assets/"+name, 200), asset) {
		t.Fatal("wrong file")
	}
	before := reads.Load()
	get("/assets/"+name, 200)
	get("/assets/"+strings.Repeat("a", 32)+".png", 404)
	missing.Store(true)
	if _, err := reader.GetVersionAsset(t.Context(), 1, version, name, 0); !errors.Is(err, query.ErrArchivedObjectLost) {
		t.Fatal(err)
	}
	if reads.Load() != before || checks.Load() != 3 {
		t.Fatalf("source reads %d, asset checks %d", reads.Load(), checks.Load())
	}
	missing.Store(false)
	const export = "/export?format=scratch"
	data := get(export, 200)
	if reads.Load() != before+1 {
		t.Fatal("export fetched source more than once")
	}
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil || len(z.File) != 2 {
		t.Fatal("invalid Scratch export", err)
	}
	expired.Store(true)
	beforeChecks := checks.Load()
	get(export, 200)
	if checks.Load() != beforeChecks+2 {
		t.Fatal("expected one refresh for expired asset")
	}
	missing.Store(true)
	if !bytes.Contains(get(export, 409), []byte(name)) {
		t.Fatal("missing asset not identified")
	}
	corrupt.Store(true)
	get("/raw", 503)
	get(export, 503)
}

func TestMirrorVersionExports(t *testing.T) {
	reader, err := query.New(testpostgres.New(t, "../../../migrations"))
	if err != nil {
		t.Fatal(err)
	}
	assets := map[string][]byte{}
	var names []string
	sources := map[string][]byte{}
	var versions []string
	var costumes []map[string]string
	for _, data := range []string{"<svg/>", "<svg><g/></svg>"} {
		name := fmt.Sprintf("%x.svg", md5.Sum([]byte(data)))
		names = append(names, name)
		assets[name] = []byte(data)
		costumes = append(costumes, map[string]string{"md5ext": name})
		raw, _ := json.Marshal(map[string]any{"targets": []any{map[string]any{"costumes": costumes}}})
		v := fmt.Sprintf("%x", sha256.Sum256(raw))
		versions = append(versions, v)
		sources[v] = raw
	}
	var cached sync.Map
	var misses atomic.Int32
	var offline, wrong atomic.Bool
	objects := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/")
		if raw, ok := sources[key]; ok {
			w.Write(raw)
			return
		}
		data, ok := assets[key]
		if !ok {
			t.Error(key)
			w.WriteHeader(404)
			return
		}
		if _, hit := cached.Load(key); !hit {
			if offline.Load() {
				w.WriteHeader(404)
				return
			}
			if wrong.Load() {
				w.Write([]byte("placeholder"))
				return
			}
			if _, exists := cached.LoadOrStore(key, true); !exists {
				misses.Add(1)
			}
		}
		w.Write(data)
	}))
	defer objects.Close()
	previous := http.DefaultTransport
	http.DefaultTransport = objects.Client().Transport
	defer func() { http.DefaultTransport = previous }()
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc := json.NewEncoder(w)
		if strings.HasSuffix(r.URL.Path, "/files") {
			var requested []string
			if err := json.NewDecoder(r.Body).Decode(&requested); err != nil {
				t.Error(err)
			}
			files := map[string]api.WorkFile{}
			for _, name := range requested {
				files[name] = api.WorkFile{OnDemand: true, URL: objects.URL + "/" + name}
			}
			enc.Encode(files)
			return
		}
		version := strings.TrimPrefix(r.URL.Path, api.WorksPath+"1/versions/")
		enc.Encode(api.WorkFile{Uploaded: time.Unix(1, 0), Format: "scratch3_json", Size: int64(len(sources[version])), URL: objects.URL + "/" + version})
	}))
	defer service.Close()
	repo := api.RepositoryClient{BaseURL: service.URL, Client: service.Client(), Token: "reader"}
	reader.Client = api.WorkClient{RepositoryClient: repo}
	h, err := web.NewHandler(web.Ports{ProjectReader: reader, Files: reader, Exports: reader, Objects: repo}, false)
	if err != nil {
		t.Fatal(err)
	}
	get := func(i int, path string, want int) []byte {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/projects/1/versions/"+versions[i]+path, nil))
		if w.Code != want {
			t.Fatalf("%s: %d %.200s", path, w.Code, w.Body.Bytes())
		}
		return w.Body.Bytes()
	}
	const native = "/export?format=scratch"
	verify := func(i int) {
		t.Helper()
		data := get(i, native, 200)
		z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil || len(z.File) != i+2 {
			t.Fatal("invalid SB3", err)
		}
		for _, name := range append([]string{"project.json"}, names[:i+1]...) {
			f, err := z.Open(name)
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(f)
			f.Close()
			want := assets[name]
			if name == "project.json" {
				want = sources[versions[i]]
			}
			if err != nil || !bytes.Equal(got, want) {
				t.Fatal(name, err)
			}
		}
	}
	wrong.Store(true)
	get(0, "/assets/"+names[0], 502)
	if !bytes.Contains(get(0, native, 409), []byte("bad_hash")) {
		t.Fatal("bad hash not reported")
	}
	wrong.Store(false)
	verify(0)
	if misses.Load() != 1 {
		t.Fatal(misses.Load())
	}
	offline.Store(true)
	if !bytes.Contains(get(1, native, 409), []byte(names[1])) {
		t.Fatal("missing name")
	}
	get(1, "/export?allowIncomplete=true", 200)
	if !bytes.Equal(get(1, "/raw", 200), sources[versions[1]]) {
		t.Fatal("lost source")
	}
	offline.Store(false)
	verify(1)
	offline.Store(true)
	verify(0)
	verify(1)
	if misses.Load() != 2 {
		t.Fatal(misses.Load())
	}
}
