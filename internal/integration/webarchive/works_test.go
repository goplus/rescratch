package webarchive_test

import (
	"archive/zip"
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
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
	var missing, corrupt atomic.Bool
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
				files[name] = api.WorkFile{Size: int64(len(asset)), URL: objects.URL + "/asset"}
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
	h, err := web.NewHandler(web.Ports{ProjectReader: reader, Files: reader, Exports: reader, Marker: reader, Objects: repo}, false)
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
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil || len(z.File) != 2 {
		t.Fatal("invalid Scratch export", err)
	}
	missing.Store(true)
	if !bytes.Contains(get(export, 409), []byte(name)) {
		t.Fatal("missing asset not identified")
	}
	corrupt.Store(true)
	get(export, 503)
}
