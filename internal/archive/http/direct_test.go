package archivehttp_test

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
)

type stagedStore struct {
	archive.Backend
	staged sync.Map
}

func (*stagedStore) DirectEnabled() bool { return true }
func (*stagedStore) Grant(_ context.Context, key string, _ int64, _ time.Time) (api.UploadGrant, error) {
	return api.UploadGrant{Key: key, Token: "test"}, nil
}
func (s *stagedStore) VerifyDirect(_ context.Context, key string, in api.UploadIntent) error {
	v, ok := s.staged.Load(key)
	if !ok {
		return fs.ErrNotExist
	}
	data := v.([]byte)
	if int64(len(data)) != in.Size || fmt.Sprintf("%x", sha256.Sum256(data)) != in.SHA256 || in.MD5 != "" && fmt.Sprintf("%x", md5.Sum(data)) != in.MD5 {
		return archive.ErrHashMismatch
	}
	return nil
}
func (s *stagedStore) upload(t *testing.T, ctx context.Context, key string, data []byte) {
	t.Helper()
	f, cleanup, err := s.Stage()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if _, err = f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	if err = s.Put(ctx, key, f.Name()); err != nil {
		t.Fatal(err)
	}
	s.staged.Store(key, data)
}
func (s *stagedStore) Discard(_ context.Context, keys []string) error {
	for _, key := range keys {
		s.staged.Delete(key)
	}
	return nil
}

func TestExampleDirectUpload(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	dir := t.TempDir()
	local, err := blob.OpenLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	b := &stagedStore{Backend: local}
	objects := storage.NewObjects(storage.NewSnapshots(db), b)
	defer objects.Close()
	h, err := archivehttp.NewHandlerWithReader(storage.NewCatalog(db, objects), objects, "publisher", "", "reader", nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	c := api.RepositoryClient{Client: srv.Client(), BaseURL: srv.URL, Token: "publisher", MaxObjectBytes: 64 << 20}
	const repo = "scratch-41"
	for _, r := range []string{repo, "scratch-42"} {
		if err = c.EnsureRepo(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	data := []byte("hello")
	in := api.UploadIntent{Kind: "asset", Member: "asset.svg", Size: 5, SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), MD5: fmt.Sprintf("%x", md5.Sum(data))}
	reader := c
	reader.Token = "reader"
	if _, err = reader.PrepareUpload(ctx, repo, []api.UploadIntent{in}); err == nil {
		t.Fatal("reader received grant")
	}
	prepare := func(repo string) api.UploadGrant {
		g, e := c.PrepareUpload(ctx, repo, []api.UploadIntent{in})
		if e != nil {
			t.Fatal(e)
		}
		return g[0]
	}
	g := prepare(repo)
	if g.State != "upload" || g.ID == "" || prepare(repo).ID != g.ID {
		t.Fatal("missing stable grant")
	}
	confirm := []api.UploadConfirmation{{ID: g.ID}}
	if r, e := c.CompleteUpload(ctx, "scratch-42", confirm); e != nil || r[0].State != "rejected" {
		t.Fatal(r, e)
	}
	b.staged.Store(g.Key, []byte("wrong"))
	if r, e := c.CompleteUpload(ctx, repo, confirm); e != nil || r[0].State != "rejected" {
		t.Fatal(r, e)
	}
	if _, ok, e := c.Check(ctx, repo, "sha256", in.SHA256); ok || e != nil {
		t.Fatal(ok, e)
	}
	// Both repos upload the same new bytes. Confirm in reverse order with a duplicate.
	x := api.UploadIntent{Kind: "source", Member: "project.json", Size: 3, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("abc"))), Repo: repo}
	y := x
	y.Repo = "scratch-42"
	if _, e := c.PrepareUpload(ctx, repo, []api.UploadIntent{x, y}); e == nil {
		t.Fatal("repo override")
	}
	if _, e := reader.PrepareUpload(ctx, "", []api.UploadIntent{x, y}); e == nil {
		t.Fatal("unauthorized batch")
	}
	grants, e := c.PrepareUpload(ctx, "", []api.UploadIntent{x, y})
	if e != nil || len(grants) != 2 || grants[0].Key == grants[1].Key {
		t.Fatal(grants, e)
	}
	for _, grant := range grants {
		b.upload(t, ctx, grant.Key, []byte("abc"))
	}
	first := api.UploadConfirmation{Repo: x.Repo, ID: grants[0].ID}
	second := api.UploadConfirmation{Repo: y.Repo, ID: grants[1].ID}
	batch := []api.UploadConfirmation{second, first, first}
	results, e := c.CompleteUpload(ctx, "", batch)
	if e != nil || len(results) != len(batch) {
		t.Fatal(results, e)
	}
	for i, v := range results {
		if v.ID != batch[i].ID || v.State != "ready" {
			t.Fatal(results)
		}
	}
	previous := g.ID
	g = prepare(repo)
	if g.ID == previous || g.State != "upload" {
		t.Fatal("bad content must retire its temporary key")
	}
	confirm[0].ID = g.ID
	b.upload(t, ctx, g.Key, data)
	if _, ok, e := c.Check(ctx, repo, "sha256", in.SHA256); ok || e != nil {
		t.Fatal("unregistered object visible", e)
	}
	// Simulate a worker disappearing after upload. A new attempt can confirm by content.
	in.Member = "different-attempt"
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			r, e := c.PrepareUpload(ctx, repo, []api.UploadIntent{in})
			if e != nil || r[0].State != "ready" {
				t.Error(r, e)
			}
		})
	}
	wg.Wait()
	var key string
	if err = db.QueryRow("SELECT object_key FROM mirror.blobs WHERE content_hash=$1", in.SHA256).Scan(&key); err != nil || key != g.Key {
		t.Fatal("original key not adopted", key, err)
	}

	if r, e := c.CompleteUpload(ctx, repo, append(confirm, api.UploadConfirmation{ID: "invalid"})); e != nil || r[0].State != "ready" || r[1].State != "rejected" {
		t.Fatal(r, e)
	}
	if obj, ok, e := c.Check(ctx, repo, "md5", in.MD5); !ok || e != nil || obj.SHA256 != in.SHA256 {
		t.Fatal(obj, ok, e)
	}
	if hit := prepare(repo); hit.State != "ready" {
		t.Fatal("verified content not reused", hit.State)
	}
	// An unrelated repository loses its physical object after the second grant.
	lost := x
	lost.Repo = ""
	lost.SHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte("xyz")))
	original, err := c.PrepareUpload(ctx, repo, []api.UploadIntent{lost})
	if err != nil || original[0].State != "upload" {
		t.Fatal(original, err)
	}
	b.upload(t, ctx, original[0].Key, []byte("xyz"))
	if r, e := c.CompleteUpload(ctx, repo, []api.UploadConfirmation{{ID: original[0].ID}}); e != nil || r[0].State != "ready" {
		t.Fatal(r, e)
	}
	replacement, err := c.PrepareUpload(ctx, y.Repo, []api.UploadIntent{lost})
	if err != nil || replacement[0].State != "upload" {
		t.Fatal(replacement, err)
	}
	b.upload(t, ctx, replacement[0].Key, []byte("xyz"))
	if err = os.Remove(filepath.Join(dir, original[0].Key)); err != nil {
		t.Fatal(err)
	}
	if r, e := c.CompleteUpload(ctx, y.Repo, []api.UploadConfirmation{{ID: replacement[0].ID}}); e != nil || r[0].State != "ready" {
		t.Fatal(r, e)
	}

	// A legacy writer and a direct writer can converge on the same physical key.
	other := prepare("scratch-42")
	if other.State != "upload" {
		t.Fatal(other.State)
	}
	b.staged.Store(other.Key, data)
	if err = c.Put(ctx, "scratch-42", api.Object{SHA256: in.SHA256, Size: 5}, in.MD5, data); err != nil {
		t.Fatal(err)
	}
	if r, e := c.CompleteUpload(ctx, "scratch-42", []api.UploadConfirmation{{ID: other.ID}}); e != nil || r[0].State != "ready" {
		t.Fatal(r, e)
	}
	if _, err = db.Exec("UPDATE mirror.direct_uploads SET expires_at=now()-interval '2 days'"); err != nil {
		t.Fatal(err)
	}
	if err = objects.CleanUploads(ctx); err != nil {
		t.Fatal(err)
	}
	if _, ok := b.staged.Load(replacement[0].Key); !ok {
		t.Fatal("cleanup discarded the verified replacement")
	}
	_, a := b.staged.Load(grants[0].Key)
	_, d := b.staged.Load(grants[1].Key)
	if a == d {
		t.Fatal("expected one surviving object")
	}
	for _, r := range []string{x.Repo, y.Repo} {
		if body, ok, e := c.Read(ctx, r, lost.SHA256); e != nil || !ok || string(body) != "xyz" {
			t.Fatal("missing shared object after cleanup", r, ok, e)
		}
		if body, ok, e := c.Read(ctx, r, x.SHA256); e != nil || !ok || string(body) != "abc" {
			t.Fatal(r, ok, e)
		}
	}
	if _, ok := b.staged.Load(g.Key); !ok {
		t.Fatal("deleted live object")
	}
	if _, ok := b.staged.Load(other.Key); ok {
		t.Fatal("duplicate left behind")
	}
	if body, ok, e := c.Read(ctx, repo, in.SHA256); !ok || e != nil || string(body) != "hello" {
		t.Fatal(ok, e)
	}
}

func TestDirectRequestBoundaries(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	local, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(storage.NewSnapshots(db), local)
	defer objects.Close()
	h, err := archivehttp.NewHandlerWithReader(storage.NewCatalog(db, objects), objects, "publisher", "", "reader", nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	c := api.RepositoryClient{Client: srv.Client(), BaseURL: srv.URL, Token: "publisher"}
	const repo = "scratch-41"
	if err := c.EnsureRepo(ctx, repo); err != nil {
		t.Fatal(err)
	}
	in := api.UploadIntent{Repo: repo, Member: "project.json", Kind: "source", Size: 3, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("abc")))}
	for _, items := range [][]api.UploadIntent{nil, make([]api.UploadIntent, 65), {{Repo: "bad/repo"}}} {
		if _, err := c.PrepareUpload(ctx, "", items); err == nil {
			t.Fatal("invalid batch accepted", len(items))
		}
	}
	resp, err := c.ServiceRequest(ctx, http.MethodPost, archivehttp.InternalPrefix+"uploads/prepare", "application/json", "", []byte("[]"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatal(resp.StatusCode)
	}
	anon := c
	anon.Token = "invalid"
	if _, err := anon.PrepareUpload(ctx, "", []api.UploadIntent{in}); err == nil {
		t.Fatal("invalid token accepted")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := c.PrepareUpload(cancelled, "", []api.UploadIntent{in}); err == nil {
		t.Fatal("cancelled request succeeded")
	}
	// A local backend can receive requests while executors are rolling back.
	if r, e := c.PrepareUpload(ctx, "", []api.UploadIntent{in}); e != nil || r[0].State != "proxy" {
		t.Fatal(r, e)
	}
	if r, e := c.CompleteUpload(ctx, "", []api.UploadConfirmation{{Repo: repo, ID: "old"}}); e != nil || r[0].State != "retry" {
		t.Fatal(r, e)
	}
	if err := objects.CleanUploads(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestDirectRepairAndCleanup(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	dir := t.TempDir()
	local, err := blob.OpenLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	b := &stagedStore{Backend: local}
	objects := storage.NewObjects(storage.NewSnapshots(db), b)
	defer objects.Close()
	const repo = "scratch-41"
	if _, err := objects.Snapshots().CreateRepository(ctx, repo); err != nil {
		t.Fatal(err)
	}
	in := api.UploadIntent{Member: "project.json", Kind: "source", Size: 3, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("abc")))}
	const caller = "publisher"
	invalid := in
	invalid.Size = 0
	if _, err := objects.PrepareUpload(ctx, caller, repo, invalid); !errors.Is(err, archive.ErrInvalidArgument) {
		t.Fatal(err)
	}
	if _, err := objects.PrepareUpload(ctx, caller, "scratch-99", in); err == nil {
		t.Fatal("unknown repo accepted")
	}
	g, err := objects.PrepareUpload(ctx, caller, repo, in)
	if err != nil || g.State != "upload" {
		t.Fatal(g, err)
	}
	b.upload(t, ctx, g.Key, []byte("abc"))
	if r, e := objects.CompleteUpload(ctx, caller, repo, g.ID); e != nil || r.State != "ready" {
		t.Fatal(r, e)
	}
	if err := os.Remove(filepath.Join(dir, g.Key)); err != nil {
		t.Fatal(err)
	}
	// The first check discovers the loss. Later attempts see the recorded missing status.
	for range 2 {
		if r, e := objects.PrepareUpload(ctx, caller, repo, in); e != nil || r.State != "proxy" {
			t.Fatal(r, e)
		}
	}
	if err := objects.CleanUploads(ctx); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := objects.CleanUploads(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
