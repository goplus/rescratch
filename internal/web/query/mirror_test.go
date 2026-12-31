package query

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestMirrorPreviewAndInventory(t *testing.T) {
	asset := []byte("<svg/>")
	name := fmt.Sprintf("%x.svg", md5.Sum(asset))
	source := []byte(fmt.Sprintf(`{"targets":[{"costumes":[{"md5ext":%q},{"md5ext":%q}]}]}`, name, name))
	version := fmt.Sprintf("%x", sha256.Sum256(source))
	var requests atomic.Int32
	mirror := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("leaked auth")
		}
		switch r.URL.Path {
		case "/source":
			w.Write(source)
		case "/" + name:
			requests.Add(1)
			w.Write(asset)
		case "/wrong":
			w.Write([]byte("wrong image"))
		case "/timeout":
			w.WriteHeader(504)
		default:
			w.WriteHeader(404)
		}
	}))
	defer mirror.Close()
	old := workHTTP
	workHTTP = mirror.Client()
	defer func() { workHTTP = old }()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		enc := json.NewEncoder(w)
		switch r.URL.Path {
		case api.WorksPath + "1/versions/" + version:
			enc.Encode(api.WorkFile{Format: "scratch3_json", URL: mirror.URL + "/source", Size: int64(len(source)), Uploaded: time.Now()})
		case api.WorksPath + "1/files":
			enc.Encode(map[string]api.WorkFile{name: {OnDemand: true, URL: mirror.URL + "/" + name}})
		default:
			t.Error(r.URL.Path)
		}
	}))
	defer srv.Close()
	s := Reader{Client: api.WorkClient{RepositoryClient: api.RepositoryClient{BaseURL: srv.URL, Token: "reader", Client: srv.Client()}}}
	ctx := t.Context()
	d, err := s.GetVersion(ctx, 1, version, 0)
	if err != nil || !d.Version.OnDemand || d.Version.Complete || len(d.Assets) != 1 || d.Assets[0].Status != "on_demand" || d.Assets[0].ByteSize != nil || len(d.MissingAssets) > 0 {
		t.Fatal(d, err)
	}
	plan, err := s.GetExportPlan(ctx, 1, version, 0)
	if err != nil || len(plan.Files) != 2 || plan.Files[0].OnDemand == plan.Files[1].OnDemand || requests.Load() != 0 {
		t.Fatal(plan, err)
	}
	if _, err := s.GetVersionAsset(ctx, 1, version, strings.Repeat("a", 32)+".png", 0); !errors.Is(err, ErrAssetNotFound) {
		t.Fatal(err)
	}
	f, err := s.GetVersionAsset(ctx, 1, version, name, 0)
	if err != nil || !bytes.Equal(f.Data, asset) || requests.Load() != 1 {
		t.Fatal(f, err)
	}
	for path, want := range map[string]error{"/missing": ErrAssetNotFound, "/timeout": ErrStorageUnavailable, "/wrong": ErrMirrorDigest} {
		if _, err := ReadMirrorAsset(ctx, mirror.URL+path, name); !errors.Is(err, want) {
			t.Fatal(path, err)
		}
	}
	if _, err := readMirror(ctx, mirror.URL+"/source", 1); !errors.Is(err, ErrStorageUnavailable) {
		t.Fatal(err)
	}
	if _, err := ReadMirrorAsset(ctx, "http://invalid", name); !errors.Is(err, ErrStorageUnavailable) {
		t.Fatal(err)
	}
	if _, err := ReadMirrorAsset(ctx, mirror.URL, "../x"); !errors.Is(err, ErrAssetNotFound) {
		t.Fatal(err)
	}
}
func TestMirrorVisibility(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	_, err := db.Exec(`INSERT INTO archive.projects(project_id,author_id,author,status,version,archived_at,format,asset_count,on_demand)
 VALUES(1,22,'owner','active',decode(repeat('ab',32),'hex'),now(),'scratch3_json',1,true),
 (2,23,'hidden','gone',decode(repeat('ab',32),'hex'),now(),'scratch3_json',1,true)`)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	mirror := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		size := image.Rect(0, 0, 90, 90)
		if strings.HasSuffix(r.URL.Path, "thumbnail") {
			size = image.Rect(0, 0, 480, 360)
		}
		png.Encode(w, image.NewRGBA(size))
	}))
	defer mirror.Close()
	old := workHTTP
	workHTTP = mirror.Client()
	defer func() { workHTTP = old }()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(api.WorkFile{OnDemand: true, URL: mirror.URL + r.URL.Path})
	}))
	defer srv.Close()
	s := Reader{db: db, MirrorImages: true, Client: api.WorkClient{RepositoryClient: api.RepositoryClient{BaseURL: srv.URL, Token: "reader", Client: srv.Client()}}}
	ctx := t.Context()
	items, err := s.ListProjects(ctx, ProjectFilter{Limit: 10, Source: "on_demand"})
	if err != nil || len(items) != 2 || !items[0].CurrentVersion.OnDemand || items[0].CurrentVersion.Complete || items[0].AuthorAvatarPath == "" || items[0].ThumbnailPath == "" || items[1].ThumbnailPath != "" || items[1].AuthorAvatarPath != "" {
		t.Fatal(items, err)
	}
	hidden, err := s.ListProjects(ctx, ProjectFilter{Limit: 10, AuthorID: 23})
	if err != nil || len(hidden) != 0 {
		t.Fatal(hidden, err)
	}
	if _, err := s.GetThumbnail(ctx, 1, new(int64(1))); !errors.Is(err, ErrThumbnailNotFound) {
		t.Fatal(err)
	}
	if _, err := s.GetAvatar(ctx, 23); !errors.Is(err, ErrAvatarNotFound) {
		t.Fatal(err)
	}
	if _, err := s.GetThumbnail(ctx, 2, nil); !errors.Is(err, ErrThumbnailNotFound) {
		t.Fatal(err)
	}
	if calls.Load() != 0 {
		t.Fatal("unexpected mirror GET")
	}
	if ref, err := s.GetAvatar(ctx, 22); err != nil || len(ref.Data) == 0 {
		t.Fatal(err)
	}
	if ref, err := s.GetThumbnail(ctx, 1, nil); err != nil || len(ref.Data) == 0 {
		t.Fatal(err)
	}
	if _, err := s.GetAvatar(ctx, 22); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE archive.projects SET status='gone' WHERE project_id=1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetAvatar(ctx, 22); !errors.Is(err, ErrAvatarNotFound) {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
}

func TestAssetIndexSurvivesFirstCancellation(t *testing.T) {
	source := []byte(`{"targets":[]}`)
	version := fmt.Sprintf("%x", sha256.Sum256(source))
	var calls atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	mirror := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		<-release
		w.Write(source)
	}))
	defer mirror.Close()
	old := workHTTP
	workHTTP = mirror.Client()
	defer func() { workHTTP = old }()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(api.WorkFile{Format: "scratch3_json", URL: mirror.URL, Size: int64(len(source))})
	}))
	defer srv.Close()
	s := Reader{Client: api.WorkClient{RepositoryClient: api.RepositoryClient{BaseURL: srv.URL, Token: "reader", Client: srv.Client()}}}
	lookup := func(ctx context.Context) error {
		_, err := s.GetVersionAsset(ctx, 1, version, strings.Repeat("a", 32)+".png", 0)
		return err
	}
	first, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- lookup(first) }()
	select {
	case <-entered:
	case err := <-done:
		close(release)
		t.Fatal(err)
	}
	cancel()
	err := <-done
	close(release)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := lookup(t.Context()); !errors.Is(err, ErrAssetNotFound) || calls.Load() != 1 {
		t.Fatal(err, calls.Load())
	}
}
