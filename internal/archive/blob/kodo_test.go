package blob

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/goplus/rescratch/internal/archive"
	"github.com/qiniu/go-sdk/v7/auth"
	"github.com/qiniu/go-sdk/v7/client"
	kodo "github.com/qiniu/go-sdk/v7/storage"
	"github.com/qiniu/go-sdk/v7/storagev2/apis"
	"github.com/qiniu/go-sdk/v7/storagev2/apis/batch_ops"
	"github.com/qiniu/go-sdk/v7/storagev2/http_client"
	"github.com/qiniu/go-sdk/v7/storagev2/objects"
	"github.com/qiniu/go-sdk/v7/storagev2/uploader"
	"github.com/qiniu/go-sdk/v7/storagev2/uptoken"
)

func TestKodoUploadScopeAndBytes(t *testing.T) {
	const logical = "repository/aa/object"
	const physical = "sandbox/nested/" + logical
	credentials := auth.New("test-access-key", "test-secret-key")
	type upload struct {
		key, scope string
		body       []byte
		err        error
	}
	received := make(chan upload, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		result := upload{}
		w.Header().Set("X-Reqid", "mock-request")
		defer func() {
			if result.err != nil {
				t.Logf("mock upload error: %v", result.err)
			}
			select {
			case received <- result:
			default:
			}
		}()
		if result.err = r.ParseMultipartForm(1 << 20); result.err != nil {
			w.WriteHeader(400)
			return
		}
		result.key = r.FormValue("key")
		policy, err := uptoken.NewParser(r.FormValue("token")).GetPutPolicy(r.Context())
		if err != nil {
			result.err = err
			w.WriteHeader(400)
			return
		}
		result.scope, _ = policy.GetScope()
		file, _, err := r.FormFile("file")
		if err != nil {
			result.err = err
			w.WriteHeader(400)
			return
		}
		defer file.Close()
		result.body, result.err = io.ReadAll(file)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"key":"sandbox/nested/repository/aa/object","hash":"mock-etag"}`)
	}))
	defer server.Close()
	region := &kodo.Region{SrcUpHosts: []string{server.URL}}
	manager := uploader.NewUploadManager(&uploader.UploadManagerOptions{
		Options: http_client.Options{Regions: region, UseInsecureProtocol: true},
	})
	backend := &kodoBackend{
		config:      KodoConfig{Bucket: "test-bucket", Prefix: "sandbox/nested"},
		credentials: credentials,
		upload:      manager.UploadFile,
	}
	dir := t.TempDir()
	for _, raw := range [][]byte{{0, 255, 13, 10}, {}} {
		staged := filepath.Join(dir, "staged")
		if err := os.WriteFile(staged, raw, 0600); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		err := backend.Put(ctx, logical, staged)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		got := <-received
		if got.err != nil || got.key != physical || got.scope != "test-bucket:"+physical || !bytes.Equal(got.body, raw) {
			t.Fatalf("unexpected upload: %+v", got)
		}
	}
	if err := backend.Put(t.Context(), "../outside", "unused"); !errors.Is(err, archive.ErrInvalidArgument) {
		t.Fatalf("out-of-prefix upload: %v", err)
	}
}

func TestKodoReadAvailability(t *testing.T) {
	const key = "repository/aa/object"
	raw := []byte("file bytes")
	var statErr error
	backend := &kodoBackend{
		config: KodoConfig{Bucket: "test-bucket", Prefix: "sandbox"},
		stat: func(_ context.Context, remoteKey string) (*objects.ObjectDetails, error) {
			if remoteKey != "sandbox/"+key {
				t.Errorf("unexpected stat key %q", remoteKey)
			}
			return &objects.ObjectDetails{Size: int64(len(raw))}, statErr
		},
		get: func(bucket, remoteKey string, input *kodo.GetObjectInput) (*kodo.GetObjectOutput, error) {
			if bucket != "test-bucket" || remoteKey != "sandbox/"+key || input.Context != t.Context() {
				t.Error("download did not use the configured bucket, prefix and request context")
			}
			return &kodo.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(raw)), ContentLength: -1}, nil
		},
	}
	body, err := backend.Open(t.Context(), key, int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(body)
	_ = body.Close()
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("download differed: %v", err)
	}
	if err := backend.Check(t.Context(), key, int64(len(raw))+1); !errors.Is(err, archive.ErrObjectSize) {
		t.Fatalf("wrong remote size: %v", err)
	}
	statErr = &client.ErrorInfo{Code: 612}
	if err := backend.Check(t.Context(), key, int64(len(raw))); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing remote object: %v", err)
	}
	statErr = errors.New("unexpected SDK error")
	if err := backend.Check(t.Context(), key, int64(len(raw))); !errors.Is(err, archive.ErrUnavailable) {
		t.Fatalf("remote service failure: %v", err)
	}
}

func TestKodoRequiresExplicitPrefixAndCredentials(t *testing.T) {
	cfg := KodoConfig{Bucket: "xscratch", Region: "na0", Prefix: "sandbox"}
	if _, err := OpenKodo(cfg, "", ""); err == nil {
		t.Fatal("missing credentials were accepted")
	}
	for _, prefix := range []string{"", "/sandbox", "sandbox/../other", "sandbox/"} {
		invalid := cfg
		invalid.Prefix = prefix
		if _, err := OpenKodo(invalid, "test-access-key", "test-secret-key"); err == nil {
			t.Errorf("invalid prefix %q was accepted", prefix)
		}
	}
	store, err := OpenKodo(cfg, "test-access-key", "test-secret-key")
	if err != nil {
		t.Fatal(err)
	}
	_ = store.Close()
}

func TestKodoRejectsFailedOrMismatchedUploadReceipt(t *testing.T) {
	const key = "repository/aa/object"
	for _, tc := range []struct {
		name, receiptKey, hash string
		err                    error
	}{
		{"upload failed", "sandbox/" + key, "etag", errors.New("SDK error with signed URL")},
		{"wrong key", "sandbox/wrong", "etag", nil},
		{"missing hash", "sandbox/" + key, "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &kodoBackend{
				config:      KodoConfig{Bucket: "test-bucket", Prefix: "sandbox"},
				credentials: auth.New("test-access-key", "test-secret-key"),
				upload: func(_ context.Context, _ string, _ *uploader.ObjectOptions, result any) error {
					*result.(*kodo.PutRet) = kodo.PutRet{Key: tc.receiptKey, Hash: tc.hash}
					return tc.err
				},
			}
			if err := backend.Put(t.Context(), key, "unused"); err != archive.ErrUnavailable {
				t.Fatalf("expected sanitized upload failure, got %v", err)
			}
		})
	}
}

func TestKodoDownloadClosesFailedResponses(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{"size mismatch", nil, archive.ErrObjectSize},
		{"object disappeared", &client.ErrorInfo{Code: 404}, fs.ErrNotExist},
		{"SDK error", errors.New("SDK error with signed URL"), archive.ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			responseBody := &closeTrackingBody{Reader: strings.NewReader("truncated")}
			backend := &kodoBackend{
				config: KodoConfig{Bucket: "test-bucket", Prefix: "sandbox"},
				get: func(_, _ string, _ *kodo.GetObjectInput) (*kodo.GetObjectOutput, error) {
					return &kodo.GetObjectOutput{Body: responseBody, ContentLength: 9}, tc.err
				},
			}
			body, err := backend.Open(t.Context(), "repository/aa/object", 10)
			if body != nil || err != tc.want || !responseBody.closed {
				t.Fatalf("expected closed failed download, got body=%v err=%v closed=%v", body, err, responseBody.closed)
			}
		})
	}
}

type closeTrackingBody struct {
	io.Reader
	closed bool
}

func (b *closeTrackingBody) Close() error {
	b.closed = true
	return nil
}

func TestKodoCheckBatch(t *testing.T) {
	store, err := OpenKodo(KodoConfig{Bucket: "xscratch", Region: "na0", Prefix: "sandbox"}, "test-access-key", "test-secret-key")
	if err != nil {
		t.Fatal(err)
	}
	b := store.(*kodoBackend)
	targets := make([]archive.ObjectCheckTarget, 5)
	for i := range targets {
		targets[i] = archive.ObjectCheckTarget{Key: "repository/aa/object", Size: 12}
	}
	reply := &apis.BatchOpsResponse{OperationResponses: batch_ops.OperationResponses{
		{Code: 200, Data: batch_ops.OperationResponseData{Hash: "hash", Size: 12}},
		{Code: 612}, {Code: 200, Data: batch_ops.OperationResponseData{Hash: "hash", Size: 13}},
		{Code: 200, Data: batch_ops.OperationResponseData{Hash: "hash", Status: 1, Size: 12}}, {Code: 503},
	}}
	b.batch = func(_ context.Context, r *apis.BatchOpsRequest, o *apis.Options) (*apis.BatchOpsResponse, error) {
		if len(r.Operations) != 5 || !strings.HasPrefix(r.Operations[0], "stat/") || o.OverwrittenBucketName != "xscratch" {
			t.Fatalf("invalid batch %v", r)
		}
		return reply, nil
	}
	got, err := b.CheckBatch(t.Context(), targets)
	if err != nil || len(got) != 5 {
		t.Fatal(got, err)
	}
	for i, want := range []error{nil, fs.ErrNotExist, archive.ErrObjectSize, archive.ErrUnavailable, archive.ErrUnavailable} {
		if !errors.Is(got[i], want) {
			t.Fatal(i, got[i])
		}
	}
	reply.OperationResponses = reply.OperationResponses[:1]
	if _, err = b.CheckBatch(t.Context(), targets); !errors.Is(err, archive.ErrUnavailable) {
		t.Fatal(err)
	}
}
