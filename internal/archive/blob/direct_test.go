package blob

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/qiniu/go-sdk/v7/storagev2/apis"
	"github.com/qiniu/go-sdk/v7/storagev2/apis/batch_ops"
)

func TestDirectGrantAndHash(t *testing.T) {
	var calls []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") == "" || r.URL.Path != "/prefix/direct/id" {
			t.Error("unsigned or incorrect target")
		}
		op := strings.Split(r.URL.RawQuery, "&")[0]
		calls = append(calls, op)
		fmt.Fprintf(w, `{"hash":%q,"fsize":5}`, strings.TrimPrefix(op, "qhash/"))
	}))
	defer srv.Close()
	old := hashClient
	hashClient = srv.Client()
	defer func() { hashClient = old }()
	store, err := OpenKodo(KodoConfig{Bucket: "bucket", Region: "na0", Prefix: "prefix", HashDomain: srv.URL}, "test", "secret")
	if err != nil {
		t.Fatal(err)
	}
	b := store.(*kodoBackend)
	stat := batch_ops.OperationResponseData{Hash: "etag", Size: 5, Md5: "abcdef"}
	b.batch = func(ctx context.Context, r *apis.BatchOpsRequest, o *apis.Options) (*apis.BatchOpsResponse, error) {
		if len(r.Operations) != 1 || !strings.HasPrefix(r.Operations[0], "stat/") {
			t.Error("expected stat")
		}
		return &apis.BatchOpsResponse{OperationResponses: batch_ops.OperationResponses{{Code: 200, Data: stat}}}, nil
	}

	expiry := time.Now().Add(time.Minute)
	g, err := b.Grant(t.Context(), "direct/id", 5, expiry)
	if err != nil || !validDomain(g.Endpoint) {
		t.Fatal(err, g.Endpoint)
	}
	raw, err := base64.URLEncoding.DecodeString(strings.Split(g.Token, ":")[2])
	if err != nil {
		t.Fatal(err)
	}
	var p struct {
		Scope                                      string
		InsertOnly, FsizeMin, FsizeLimit, Deadline int64
	}
	if json.Unmarshal(raw, &p) != nil || p.Scope != "bucket:prefix/direct/id" || p.InsertOnly != 1 || p.FsizeMin != 5 || p.FsizeLimit != 5 || p.Deadline != expiry.Unix() {
		t.Fatal(p)
	}
	in := api.UploadIntent{Size: 5, SHA256: "sha256", MD5: "abcdef"}
	if err = b.VerifyDirect(t.Context(), "direct/id", in); err != nil || strings.Join(calls, ",") != "qhash/sha256" {
		t.Fatal(err, calls)
	}
	in.MD5 = "incorrect"
	if err = b.VerifyDirect(t.Context(), "direct/id", in); !errors.Is(err, archive.ErrHashMismatch) || len(calls) != 1 {
		t.Fatal(err, calls)
	}
	stat.Md5 = ""
	in.MD5 = "md5"
	if err = b.VerifyDirect(t.Context(), "direct/id", in); err != nil || strings.Join(calls[1:], ",") != "qhash/sha256,qhash/md5" {
		t.Fatal(err, calls)
	}
	in.SHA256 = "wrong"
	if err = b.VerifyDirect(t.Context(), "direct/id", in); !errors.Is(err, archive.ErrHashMismatch) {
		t.Fatal(err)
	}
	b.batch = func(ctx context.Context, r *apis.BatchOpsRequest, o *apis.Options) (*apis.BatchOpsResponse, error) {
		if len(r.Operations) != 2 {
			t.Fatal("not batched")
		}
		return &apis.BatchOpsResponse{OperationResponses: batch_ops.OperationResponses{{Code: 612}, {Code: 200, Data: stat}}}, nil
	}
	info, err := b.directStats(t.Context(), []string{"absent", "available"})
	if err != nil || !errors.Is(info[0].err, fs.ErrNotExist) || info[1].err != nil || info[1].size != 5 {
		t.Fatal(info, err)
	}
}

func TestDirectStorageFailures(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "busy", 503) }))
	defer srv.Close()
	old := hashClient
	hashClient = srv.Client()
	defer func() { hashClient = old }()
	store, err := OpenKodo(KodoConfig{Bucket: "bucket", Region: "na0", Prefix: "prefix", HashDomain: srv.URL}, "test", "secret")
	if err != nil {
		t.Fatal(err)
	}
	b := store.(*kodoBackend)
	if !b.DirectEnabled() {
		t.Fatal("direct upload disabled")
	}
	ctx := t.Context()
	for _, tc := range []struct {
		name  string
		reply batch_ops.OperationResponses
		want  error
	}{
		{"short response", nil, archive.ErrUnavailable},
		{"missing", batch_ops.OperationResponses{{Code: 612}}, fs.ErrNotExist},
		{"busy", batch_ops.OperationResponses{{Code: 503}}, archive.ErrUnavailable},
		{"no etag", batch_ops.OperationResponses{{Code: 200}}, archive.ErrUnavailable},
		{"size mismatch", batch_ops.OperationResponses{{Code: 200, Data: batch_ops.OperationResponseData{Hash: "etag", Size: 4}}}, archive.ErrHashMismatch},
		{"hash service busy", batch_ops.OperationResponses{{Code: 200, Data: batch_ops.OperationResponseData{Hash: "etag", Size: 5}}}, archive.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b.batch = func(context.Context, *apis.BatchOpsRequest, *apis.Options) (*apis.BatchOpsResponse, error) {
				return &apis.BatchOpsResponse{OperationResponses: tc.reply}, nil
			}
			if err := b.VerifyDirect(ctx, "direct/id", api.UploadIntent{Size: 5}); !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
		})
	}
	srv.Close()
	if err := b.checkHash(ctx, "prefix/direct/id", "sha256", "digest", 5); !errors.Is(err, archive.ErrUnavailable) {
		t.Fatal(err)
	}
}

func TestDirectDiscard(t *testing.T) {
	store, err := OpenKodo(KodoConfig{Bucket: "bucket", Region: "na0", Prefix: "prefix"}, "test", "secret")
	if err != nil {
		t.Fatal(err)
	}
	b := store.(*kodoBackend)
	if b.DirectEnabled() {
		t.Fatal("missing hash domain should disable direct uploads")
	}
	keys := []string{"direct/one", "direct/two"}
	for _, tc := range []struct {
		codes []int64
		want  error
	}{
		{[]int64{200, 612}, nil}, {[]int64{404, 200}, nil}, {[]int64{200, 503}, archive.ErrUnavailable}, {[]int64{200}, archive.ErrUnavailable},
	} {
		b.batch = func(_ context.Context, r *apis.BatchOpsRequest, _ *apis.Options) (*apis.BatchOpsResponse, error) {
			if len(r.Operations) != len(keys) {
				t.Fatal(r.Operations)
			}
			for i, key := range keys {
				if r.Operations[i] != b.bucket.Object("prefix/"+key).Delete().String() {
					t.Fatal(r.Operations)
				}
			}
			out := &apis.BatchOpsResponse{}
			for _, code := range tc.codes {
				out.OperationResponses = append(out.OperationResponses, batch_ops.OperationResponse{Code: code})
			}
			return out, nil
		}
		if err := b.Discard(t.Context(), keys); !errors.Is(err, tc.want) {
			t.Fatal(tc.codes, err)
		}
	}
}
