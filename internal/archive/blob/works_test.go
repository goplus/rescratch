package blob

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/batch"
	"github.com/qiniu/go-sdk/v7/client"
	kodo "github.com/qiniu/go-sdk/v7/storage"
	"github.com/qiniu/go-sdk/v7/storagev2/apis"
	"github.com/qiniu/go-sdk/v7/storagev2/apis/batch_ops"
	"github.com/qiniu/go-sdk/v7/storagev2/apis/get_objects"
)

func TestWorkFetch(t *testing.T) {
	const hash = "4e93aeb2c90fa41236c48d267cd5d4c5"
	const name = hash + ".svg"
	for _, tc := range []struct {
		mode                    string
		want                    error
		fetched, moved, removed int
	}{
		{"hit", nil, 0, 0, 0}, {"miss", nil, 1, 1, 0}, {"invalid", archive.ErrHashMismatch, 1, 0, 1}, {"failed", archive.ErrUnavailable, 1, 0, 1}, {"concurrent", nil, 1, 1, 1},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			var fetched, moved, removed int
			b := &kodoBackend{config: KodoConfig{Bucket: "bucket", Prefix: "p"}}
			b.directQueue = batch.New(1, time.Millisecond, func(ctx context.Context, keys []string) ([]directInfo, error) {
				info := directInfo{size: 12, md5: hash}
				if keys[0] == "p/assets/"+name {
					if tc.mode != "hit" && moved == 0 {
						info.err = fs.ErrNotExist
					}
				} else if tc.mode == "invalid" {
					info.md5 = strings.Repeat("0", 32)
				}
				return []directInfo{info}, nil
			})
			b.fetch = func(ctx context.Context, r *apis.FetchObjectRequest, _ *apis.Options) (*apis.FetchObjectResponse, error) {
				fetched++
				if r.FromUrl != "https://assets.scratch.mit.edu/internalapi/asset/"+name+"/get/" || !strings.HasPrefix(r.ToEntry, "bucket:p/assets/.pending/") {
					t.Fatal(r)
				}
				if tc.mode == "failed" {
					return nil, errors.New("upstream failed")
				}
				return &apis.FetchObjectResponse{}, nil
			}
			b.moveWork = func(ctx context.Context, from, to string) error {
				moved++
				if !strings.HasPrefix(from, "p/assets/.pending/") || to != "p/assets/"+name {
					t.Fatal(from, to)
				}
				if tc.mode == "concurrent" {
					return fs.ErrExist
				}
				return nil
			}
			b.deleteWork = func(ctx context.Context, key string) error {
				removed++
				if !strings.HasPrefix(key, "p/assets/.pending/") {
					t.Fatal(key)
				}
				return nil
			}
			if err := b.Asset(t.Context(), name, true); !errors.Is(err, tc.want) || fetched != tc.fetched || moved != tc.moved || removed != tc.removed {
				t.Fatal(err, fetched, moved, removed)
			}
			if err := b.Asset(t.Context(), "../x", true); !errors.Is(err, archive.ErrInvalidArgument) {
				t.Fatal(err)
			}
		})
	}
}

func TestWorkVersionKeys(t *testing.T) {
	const prefix = "p/projects/42/"
	v := strings.Repeat("a", 64)
	b := &kodoBackend{config: KodoConfig{Bucket: "bucket", Prefix: "p"}}
	b.listWorks = func(ctx context.Context, r *apis.GetObjectsRequest, _ *apis.Options) (*apis.GetObjectsResponse, error) {
		if r.Prefix != prefix || r.Delimiter != "/" || r.Marker != "start" {
			t.Fatal(r)
		}
		return &apis.GetObjectsResponse{Marker: "next", Items: get_objects.ListedObjects{
			{Key: prefix + "metadata/" + v + ".json"}, {Key: prefix + ".pending/" + v + ".json"}, {Key: prefix + "short.json"}, {Key: prefix + v + ".json", Size: 42, PutTime: 10000000},
		}}, nil
	}
	page, err := b.Versions(t.Context(), 42, "start")
	if err != nil || page.Marker != "next" || len(page.Versions) != 1 || page.Versions[0].Version != v || page.Versions[0].Uploaded.Unix() != 1 {
		t.Fatal(page, err)
	}
}

func TestWorkPublicationChecksSourceInventory(t *testing.T) {
	const name = "4e93aeb2c90fa41236c48d267cd5d4c5.svg"
	raw := `{"targets":[{"costumes":[{"md5ext":"` + name + `"}]}]}`
	b := &kodoBackend{config: KodoConfig{Prefix: "p"}, get: func(_, _ string, _ *kodo.GetObjectInput) (*kodo.GetObjectOutput, error) {
		return &kodo.GetObjectOutput{Body: io.NopCloser(strings.NewReader(raw)), ContentLength: int64(len(raw))}, nil
	}}
	in := api.WorkCommit{SourceIntent: api.SourceIntent{Format: "scratch3_json", Version: fmt.Sprintf("%x", sha256.Sum256([]byte(raw))), Size: int64(len(raw))}, Assets: []string{}}
	if err := b.StoreSource(t.Context(), 42, in); !errors.Is(err, archive.ErrInvalidArgument) {
		t.Fatal("omitted reference", err)
	}
	in.Assets = []string{name}
	if err := b.StoreSource(t.Context(), 42, in); err != nil {
		t.Fatal(err)
	}
	in.Format = "scratch2_json"
	if err := b.StoreSource(t.Context(), 42, in); !errors.Is(err, archive.ErrInvalidArgument) {
		t.Fatal("wrong format", err)
	}
	in.Format = "scratch3_json"
	in.Version = strings.Repeat("0", 64)
	if err := b.StoreSource(t.Context(), 42, in); !errors.Is(err, archive.ErrHashMismatch) {
		t.Fatal("wrong source", err)
	}
}

func TestWorkDownloadFormats(t *testing.T) {
	v := strings.Repeat("b", 64)
	var calls atomic.Int32
	hash := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if !strings.HasPrefix(r.URL.RawQuery, "qhash/sha256") {
			t.Error("expected SHA-256 query")
		}
		fmt.Fprintf(w, `{"hash":%q,"fsize":42}`, v)
	}))
	defer hash.Close()
	old := hashClient
	hashClient = hash.Client()
	defer func() { hashClient = old }()
	store, err := OpenKodo(KodoConfig{Bucket: "bucket", Prefix: "p", Region: "na0", OriginDomain: hash.URL}, "key", "secret")
	if err != nil {
		t.Fatal(err)
	}
	b := store.(*kodoBackend)
	for format, suffix := range map[string]string{"scratch1_binary": ".sb", "sb2_zip": ".sb2", "scratch2_json": ".sb2.json", "scratch3_json": ".json"} {
		key := "p/projects/42/" + v + suffix
		b.batch = func(_ context.Context, r *apis.BatchOpsRequest, _ *apis.Options) (*apis.BatchOpsResponse, error) {
			if len(r.Operations) != 1 || r.Operations[0] != b.bucket.Object(key).Stat().String() {
				t.Error("unexpected stat")
			}
			return &apis.BatchOpsResponse{OperationResponses: batch_ops.OperationResponses{{Code: 200, Data: batch_ops.OperationResponseData{Hash: "etag", Size: 42}}}}, nil
		}
		before := calls.Load()
		start := time.Now()
		f, err := b.Download(t.Context(), 42, api.WorkVersion{Version: v, Format: format, Uploaded: time.Unix(1, 0)})
		if err != nil || f.Format != format || f.Uploaded.Unix() != 1 || !strings.Contains(f.URL, key+"?") {
			t.Fatal(format, err)
		}
		u, err := url.Parse(f.URL)
		if err != nil || !strings.HasPrefix(f.URL, hash.URL+"/") || calls.Load() != before {
			t.Fatal("indexed read should sign the origin without qhash")
		}
		deadline, err := strconv.ParseInt(u.Query().Get("e"), 10, 64)
		if err != nil || deadline < start.Add(5*time.Minute).Unix() || deadline > time.Now().Add(5*time.Minute).Unix() {
			t.Fatal("unexpected origin signature lifetime")
		}
		if err := b.VerifySource(t.Context(), 42, api.WorkVersion{Version: v, Format: format, Size: 42}); err != nil || calls.Load() != before+1 {
			t.Fatal("backfill must verify digest", err)
		}
	}
}

func TestWorkSourceUploadReplay(t *testing.T) {
	ctx := t.Context()
	const name = "4e93aeb2c90fa41236c48d267cd5d4c5.svg"
	raw := `{"targets":[{"costumes":[{"md5ext":"` + name + `"}]}]}`
	in := api.WorkCommit{SourceIntent: api.SourceIntent{Format: "scratch3_json", Version: fmt.Sprintf("%x", sha256.Sum256([]byte(raw))), Size: int64(len(raw))}, Assets: []string{name}}
	store, err := OpenKodo(KodoConfig{Bucket: "bucket", Prefix: "p", Region: "na0", OriginDomain: "https://origin.invalid"}, "key", "secret")
	if err != nil {
		t.Fatal(err)
	}
	b := store.(*kodoBackend)
	final := "p/projects/42/" + in.Version + ".json"
	objects := map[string]string{}
	b.directQueue = batch.New(1, time.Millisecond, func(ctx context.Context, keys []string) ([]directInfo, error) {
		data, ok := objects[keys[0]]
		if !ok {
			return []directInfo{{err: fs.ErrNotExist}}, nil
		}
		return []directInfo{{size: int64(len(data))}}, nil
	})
	b.get = func(_, key string, _ *kodo.GetObjectInput) (*kodo.GetObjectOutput, error) {
		data, ok := objects[key]
		if !ok {
			return nil, &client.ErrorInfo{Code: 612}
		}
		return &kodo.GetObjectOutput{Body: io.NopCloser(strings.NewReader(data)), ContentLength: int64(len(data))}, nil
	}
	grant, err := b.PrepareSource(ctx, 42, in.SourceIntent)
	if err != nil || grant.State != "upload" || grant.ID == "" || grant.Token == "" || grant.Key != "p/projects/42/.pending/"+grant.ID {
		t.Fatal("wrong upload scope", err)
	}
	in.Upload = grant.ID
	b.moveWork = func(_ context.Context, from, to string) error {
		if from != grant.Key || to != final {
			t.Fatalf("unexpected move %s to %s", from, to)
		}
		if _, exists := objects[to]; exists {
			return fs.ErrExist
		}
		objects[to] = objects[from]
		delete(objects, from)
		return nil
	}
	b.deleteWork = func(_ context.Context, key string) error { delete(objects, key); return nil }
	objects[grant.Key] = strings.Repeat("x", len(raw))
	if err := b.StoreSource(ctx, 42, in); !errors.Is(err, archive.ErrHashMismatch) || objects[final] != "" {
		t.Fatal("corrupt upload published", err)
	}
	// First publish, a retry after a lost reply, and a concurrent upload of identical content.
	for _, upload := range []bool{true, false, true} {
		if upload {
			objects[grant.Key] = raw
		}
		if err := b.StoreSource(ctx, 42, in); err != nil || objects[final] != raw || objects[grant.Key] != "" {
			t.Fatal("unexpected objects after publish", err)
		}
	}
	reused, err := b.PrepareSource(ctx, 42, in.SourceIntent)
	if err != nil || reused.State != "stored" || reused.Token != "" {
		t.Fatal("existing object should not require upload", err)
	}
	row := api.Work{ID: 42, Version: in.Version, Format: in.Format}
	for asset, want := range map[string]bool{name: true, strings.Repeat("a", 32) + ".png": false} {
		if ok, err := b.References(ctx, row, asset); err != nil || ok != want {
			t.Fatal(asset, ok, err)
		}
	}
	in.Size++
	if _, err := b.PrepareSource(ctx, 42, in.SourceIntent); !errors.Is(err, archive.ErrHashMismatch) {
		t.Fatal("size mismatch", err)
	}
}

func TestWorkBatchAvailability(t *testing.T) {
	ctx := t.Context()
	store, err := OpenKodo(KodoConfig{Bucket: "bucket", Prefix: "p", Region: "na0", OriginDomain: "https://objects.example"}, "key", "secret")
	if err != nil {
		t.Fatal(err)
	}
	b := store.(*kodoBackend)
	const hash = "4e93aeb2c90fa41236c48d267cd5d4c5"
	const name = hash + ".svg"
	stat := batch_ops.OperationResponseData{Hash: "etag", Size: 42, Md5: hash}
	replies := batch_ops.OperationResponses{{Code: 200, Data: stat}, {Code: 612}, {Code: 200, Data: stat}}
	b.batch = func(_ context.Context, r *apis.BatchOpsRequest, _ *apis.Options) (*apis.BatchOpsResponse, error) {
		if len(r.Operations) != len(replies) {
			return nil, fmt.Errorf("unexpected batch size %d", len(r.Operations))
		}
		return &apis.BatchOpsResponse{OperationResponses: replies}, nil
	}
	names := []string{name, strings.Repeat("a", 32) + ".png", strings.Repeat("b", 32) + ".svg"}
	files, err := b.AssetFiles(ctx, names)
	if err != nil || len(files) != 1 || files[name].Size != 42 || !strings.Contains(files[name].URL, "/p/assets/"+name+"?") {
		t.Fatal("expected only matching asset", err)
	}
	if _, err := b.AssetFiles(ctx, []string{"../x"}); !errors.Is(err, archive.ErrInvalidArgument) {
		t.Fatal(err)
	}
	v := strings.Repeat("a", 64)
	rows := []api.Work{{ID: 1}, {ID: 2, Version: v, Format: "scratch3_json"}, {ID: 3, Version: v, Format: "scratch2_json"}, {ID: 4, Version: v, Format: "scratch1_binary"}}
	present, err := b.Sources(ctx, rows)
	if err != nil || len(present) != 2 || !present[2] || !present[4] {
		t.Fatal(present, err)
	}
	if got, err := b.Sources(ctx, rows[:1]); err != nil || len(got) != 0 {
		t.Fatal(got, err)
	}
	replies[1].Code = 503
	if _, err := b.Sources(ctx, rows); !errors.Is(err, archive.ErrUnavailable) {
		t.Fatal("outage treated as missing source", err)
	}
	if _, err := b.AssetFiles(ctx, names); !errors.Is(err, archive.ErrUnavailable) {
		t.Fatal("outage treated as missing asset", err)
	}
}

func TestMirrorPaths(t *testing.T) {
	cfg := KodoConfig{Bucket: "rescratch", Prefix: "rescratch", Region: "na0", OriginDomain: "https://works.example", ImageDomain: "https://images.example", AssetBucket: "rescratch-asset", AssetDomain: "https://assets.example"}
	for _, bad := range []string{"", cfg.OriginDomain, cfg.AssetDomain, "https://example.org/path"} {
		x := cfg
		x.ImageDomain = bad
		if _, err := OpenWorkStorage(x, "access", "secret"); err == nil {
			t.Errorf("accepted image domain %s", bad)
		}
	}
	for _, bad := range []string{"", cfg.ImageDomain, cfg.OriginDomain, "http://example.org", "https://example.org/path", "https://example.org?", "https://example.org#"} {
		x := cfg
		x.AssetDomain = bad
		if _, err := OpenWorkStorage(x, "access", "secret"); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
	b, err := OpenWorkStorage(cfg, "access", "secret")
	if err != nil {
		t.Fatal(err)
	}
	for kind, path := range map[string]string{"avatar": "user/17_90x90.png", "thumbnail": "project/17_480x360.png"} {
		u, err := b.ImageURL(kind, 17)
		if err != nil || !strings.HasPrefix(u, cfg.ImageDomain+"/get_image/"+path+"?") || !strings.Contains(u, "token=") {
			t.Error("bad image URL", kind)
		}
	}
	if _, err := b.ImageURL("other", 1); err == nil {
		t.Fatal("kind")
	}
	if _, err := b.ImageURL("avatar", -1); err == nil {
		t.Fatal("id")
	}
	const name = "bcf454acf82e4504149f7ffe07081dbc.svg"
	const old = "4e93aeb2c90fa41236c48d267cd5d4c5.svg"
	b.batch = func(context.Context, *apis.BatchOpsRequest, *apis.Options) (*apis.BatchOpsResponse, error) {
		return &apis.BatchOpsResponse{OperationResponses: batch_ops.OperationResponses{{Code: 612}, {Code: 200, Data: batch_ops.OperationResponseData{Hash: "etag", Size: 45, Md5: old[:32]}}}}, nil
	}
	files, err := b.AssetFiles(t.Context(), []string{name, old})
	if err != nil || !files[name].OnDemand || !strings.HasPrefix(files[name].URL, cfg.AssetDomain+"/"+name+"?") || files[old].OnDemand || !strings.HasPrefix(files[old].URL, cfg.OriginDomain+"/rescratch/assets/"+old+"?") {
		t.Fatal("wrong object location", err)
	}
	hash := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"hash":%q,"fsize":45}`, old[:32])
	}))
	defer hash.Close()
	prev := hashClient
	hashClient = hash.Client()
	defer func() { hashClient = prev }()
	b.config.OriginDomain = hash.URL
	b.batch = func(context.Context, *apis.BatchOpsRequest, *apis.Options) (*apis.BatchOpsResponse, error) {
		return &apis.BatchOpsResponse{OperationResponses: batch_ops.OperationResponses{{Code: 200, Data: batch_ops.OperationResponseData{Hash: "etag", Size: 45}}}}, nil
	}
	files, err = b.AssetFiles(t.Context(), []string{name})
	if err != nil || !files[name].OnDemand {
		t.Fatal("qhash mismatch should fall back to mirror", err)
	}
}
