package blob

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/qiniu/go-sdk/v7/auth"
	kodo "github.com/qiniu/go-sdk/v7/storage"
	"github.com/qiniu/go-sdk/v7/storagev2/http_client"
	"github.com/qiniu/go-sdk/v7/storagev2/objects"
)

func TestDirectGrantAndHash(t *testing.T) {
	var calls []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") == "" || r.URL.Path != "/prefix/incoming/id" {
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
	b := &kodoBackend{credentials: auth.New("test", "secret"), config: KodoConfig{Bucket: "bucket", Region: "na0", Prefix: "prefix", HashDomain: srv.URL}, stat: func(context.Context, string) (*objects.ObjectDetails, error) {
		return &objects.ObjectDetails{Size: 5, Status: objects.EnabledStatus}, nil
	}}
	expiry := time.Now().Add(time.Minute)
	g, err := b.Grant(t.Context(), "incoming/id", 5, expiry)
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
	if json.Unmarshal(raw, &p) != nil || p.Scope != "bucket:prefix/incoming/id" || p.InsertOnly != 1 || p.FsizeMin != 5 || p.FsizeLimit != 5 || p.Deadline != expiry.Unix() {
		t.Fatal(p)
	}
	in := api.UploadIntent{Size: 5, SHA256: "sha256", MD5: "md5"}
	if err = b.VerifyDirect(t.Context(), "incoming/id", in); err != nil || strings.Join(calls, ",") != "qhash/sha256,qhash/md5" {
		t.Fatal(err, calls)
	}
	in.MD5 = "incorrect"
	if err = b.VerifyDirect(t.Context(), "incoming/id", in); !errors.Is(err, archive.ErrHashMismatch) {
		t.Fatal(err)
	}
}

func TestDirectCopyConflictChecksExistingBytes(t *testing.T) {
	// Exercise the actual SDK response mapping when another node wins the copy.
	rs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/copy/") || strings.Contains(r.URL.Path, "/force/true") {
			t.Error("unexpected copy", r.URL.Path)
		}
		w.Header().Set("X-Reqid", "test")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(614)
		fmt.Fprint(w, `{"error":"file exists"}`)
	}))
	defer rs.Close()
	hashes := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prefix/repository/aa/object" {
			t.Error(r.URL.Path)
		}
		fmt.Fprint(w, `{"hash":"actual","fsize":5}`)
	}))
	defer hashes.Close()
	old := hashClient
	hashClient = hashes.Client()
	defer func() { hashClient = old }()
	cred := auth.New("test", "secret")
	manager := objects.NewObjectsManager(&objects.ObjectsManagerOptions{Options: http_client.Options{
		Credentials: cred, Regions: &kodo.Region{RsHost: strings.TrimPrefix(rs.URL, "http://")}, UseInsecureProtocol: true,
	}})
	b := &kodoBackend{credentials: cred, bucket: manager.Bucket("bucket"), config: KodoConfig{Bucket: "bucket", Prefix: "prefix", HashDomain: hashes.URL},
		stat: func(context.Context, string) (*objects.ObjectDetails, error) {
			return &objects.ObjectDetails{Size: 5, Status: objects.EnabledStatus}, nil
		}}
	for _, tc := range []struct {
		digest string
		want   error
	}{{"actual", nil}, {"incorrect", archive.ErrHashMismatch}} {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		err := b.Promote(ctx, "incoming/id", "repository/aa/object", api.UploadIntent{SHA256: tc.digest, Size: 5})
		cancel()
		if !errors.Is(err, tc.want) {
			t.Fatal(err)
		}
	}
}
