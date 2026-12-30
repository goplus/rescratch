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
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/batch"
	kodo "github.com/qiniu/go-sdk/v7/storage"
	"github.com/qiniu/go-sdk/v7/storagev2/apis"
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
	hash := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"hash":%q,"fsize":42}`, v)
	}))
	defer hash.Close()
	old := hashClient
	hashClient = hash.Client()
	defer func() { hashClient = old }()
	store, err := OpenKodo(KodoConfig{Bucket: "bucket", Prefix: "p", Region: "na0", HashDomain: hash.URL}, "key", "secret")
	if err != nil {
		t.Fatal(err)
	}
	b := store.(*kodoBackend)
	for format, suffix := range map[string]string{"scratch1_binary": ".sb", "sb2_zip": ".sb2", "scratch2_json": ".sb2.json", "scratch3_json": ".json"} {
		key := "p/projects/42/" + v + suffix
		b.listWorks = func(ctx context.Context, r *apis.GetObjectsRequest, _ *apis.Options) (*apis.GetObjectsResponse, error) {
			if r.Prefix != "p/projects/42/"+v+"." {
				t.Fatal(r.Prefix)
			}
			return &apis.GetObjectsResponse{Items: get_objects.ListedObjects{{Key: key, Size: 42, PutTime: 10000000}}}, nil
		}
		f, err := b.Download(t.Context(), 42, v)
		if err != nil || f.Format != format || f.Uploaded.Unix() != 1 || !strings.Contains(f.URL, key+"?") {
			t.Fatal(format, f, err)
		}
	}
}
