package archivehttp_test

import (
	"crypto/md5"
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	"github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestExampleRepairHistoricalAsset(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := postgres.NewObjects(postgres.NewSnapshots(db), backend)
	defer objects.Close()
	h, err := archivehttp.NewHandlerWithReader(postgres.NewCatalog(db, objects), objects, "publisher", "", "reader", nil)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewTLSServer(h)
	defer s.Close()
	client := api.Client{Repository: api.RepositoryClient{Client: s.Client(), BaseURL: s.URL, Token: "publisher"}}
	reader := client
	reader.Repository.Token = "reader"
	const repo = "scratch-42"
	if err := client.Repository.EnsureRepo(ctx, repo); err != nil {
		t.Fatal(err)
	}
	put := func(data []byte, md string) api.Object {
		obj := api.Object{SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Size: int64(len(data))}
		if err := client.Repository.Put(ctx, repo, obj, md, data); err != nil {
			t.Fatal(err)
		}
		return obj
	}
	asset := []byte("hello")
	digest := fmt.Sprintf("%x", md5.Sum(asset))
	name := digest + ".svg"
	publish := func(key string, at time.Time, head *string, missing bool) api.Receipt {
		source := put([]byte(fmt.Sprintf(`{"targets":[],"name":"%s"}`, key)), "")
		file := api.RepositoryFile{Path: "project.json", SHA256: source.SHA256, Size: source.Size}
		p := api.Publication{ObservedAt: at, RepoID: repo, Result: "ok", Status: "complete", Metadata: &api.Metadata{ID: 42, Public: new(true)},
			Source:   &api.Source{RepositoryFile: file, Format: archivebase.ProjectFormatScratch3JSON},
			Snapshot: &api.Snapshot{Kind: archivebase.SnapshotKindReplace, ExpectedHead: head, Files: []api.RepositoryFile{file}}}
		if missing {
			p.Assets = []api.Asset{{MD5Ext: name, Status: "missing"}}
			p.Status = "partial"
		}
		raw, err := api.MarshalPublication(p)
		if err != nil {
			t.Fatal(err)
		}
		r, err := client.Publish(ctx, 42, key, raw)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	start := time.Now().UTC()
	old := publish("old", start, nil, true)
	latest := publish("new", start.Add(time.Hour), old.CommitID, false)
	version := *old.VersionID
	if r, err := reader.AssetReference(ctx, 42, version, name); err != nil || r.Object != nil {
		t.Fatal(r, err)
	}
	if _, err := reader.AssetReference(ctx, 42, *latest.VersionID, name); err == nil {
		t.Fatal("新版本未登记此素材")
	}
	obj := put(asset, digest)
	if _, err := reader.RepairAsset(ctx, 42, version, name, obj); err == nil {
		t.Fatal("只读账号修复了素材")
	}
	bad := obj
	bad.Size++
	if _, err := client.RepairAsset(ctx, 42, version, name, bad); err == nil {
		t.Fatal("接受错误的素材长度")
	}
	first, err := client.RepairAsset(ctx, 42, version, name, obj)
	if err != nil || first.Object == nil || *first.Object != obj || first.CommitID == *old.CommitID {
		t.Fatal(first, err)
	}
	again, err := client.RepairAsset(ctx, 42, version, name, obj)
	if err != nil || again.CommitID != first.CommitID {
		t.Fatal(again, err)
	}
	check, err := reader.AssetReference(ctx, 42, version, name)
	if err != nil || check.CommitID != first.CommitID || check.Object == nil || *check.Object != obj {
		t.Fatal(check, err)
	}
	state, err := client.State(ctx, 42)
	if err != nil || state.Current.VersionID != *latest.VersionID || *state.Head != *latest.CommitID {
		t.Fatal(state, err)
	}
	var complete bool
	var count int
	err = db.QueryRowContext(ctx, `SELECT complete,(SELECT count(*) FROM mirror.observations WHERE project_id=42)
		FROM mirror.project_versions WHERE project_id=42 AND version_id=$1`, version).Scan(&complete, &count)
	if err != nil || !complete || count != 2 {
		t.Fatal(complete, count, err)
	}
}
