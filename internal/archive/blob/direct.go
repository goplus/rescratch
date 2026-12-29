package blob

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/qiniu/go-sdk/v7/client"
	kodo "github.com/qiniu/go-sdk/v7/storage"
	"github.com/qiniu/go-sdk/v7/storagev2/apis"
	"github.com/qiniu/go-sdk/v7/storagev2/objects"
	"github.com/qiniu/go-sdk/v7/storagev2/uptoken"
)

func validDomain(domain string) bool {
	u, err := url.Parse(domain)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.Path == "" && u.RawQuery == "" && u.Fragment == ""
}
func (b *kodoBackend) DirectEnabled() bool { return b.config.HashDomain != "" }

func (b *kodoBackend) Grant(ctx context.Context, key string, size int64, expires time.Time) (api.UploadGrant, error) {
	region, ok := kodo.GetRegionByID(kodo.RegionID(b.config.Region))
	if !ok || len(region.SrcUpHosts) == 0 {
		return api.UploadGrant{}, archive.ErrUnavailable
	}
	remote := b.config.Prefix + "/" + key
	policy, err := uptoken.NewPutPolicyWithKey(b.config.Bucket, remote, expires)
	if err != nil {
		return api.UploadGrant{}, archive.ErrUnavailable
	}
	policy.SetInsertOnly(1).SetFsizeMin(size).SetFsizeLimit(size)
	token, err := uptoken.NewSigner(policy, b.credentials).GetUpToken(ctx)
	if err != nil {
		return api.UploadGrant{}, archive.ErrUnavailable
	}
	return api.UploadGrant{Endpoint: "https://" + region.SrcUpHosts[0], Key: remote, Token: token}, nil
}

var hashClient = &http.Client{Timeout: 20 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func (b *kodoBackend) VerifyDirect(ctx context.Context, key string, in api.UploadIntent) error {
	remote := b.config.Prefix + "/" + key
	details, err := b.stat(ctx, remote)
	if err != nil {
		return kodoReadError(err)
	}
	if details.Status != objects.EnabledStatus {
		return archive.ErrUnavailable
	}
	if details.Size != in.Size {
		return archive.ErrHashMismatch
	}
	if err = b.checkHash(ctx, remote, "sha256", in.SHA256, in.Size); err != nil {
		return err
	}
	if in.MD5 != "" {
		return b.checkHash(ctx, remote, "md5", in.MD5, in.Size)
	}
	return nil
}
func (b *kodoBackend) checkHash(ctx context.Context, key, algo, want string, size int64) error {
	signed := kodo.MakePrivateURLv2WithQueryString(b.credentials, b.config.HashDomain, key, "qhash/"+algo, time.Now().Add(time.Minute).Unix())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, signed, nil)
	if err != nil {
		return archive.ErrUnavailable
	}
	resp, err := hashClient.Do(req)
	if err != nil {
		return archive.ErrUnavailable
	}
	defer resp.Body.Close()
	var reply struct {
		Hash  string
		Fsize int64
	}
	if resp.StatusCode != 200 || json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&reply) != nil || reply.Hash == "" {
		return archive.ErrUnavailable
	}
	if reply.Fsize != size || reply.Hash != want {
		return archive.ErrHashMismatch
	}
	return nil
}
func (b *kodoBackend) Promote(ctx context.Context, stage, key string, in api.UploadIntent) error {
	remote, err := b.objectKey(key)
	if err != nil {
		return err
	}
	err = b.bucket.Object(b.config.Prefix+"/"+stage).CopyTo(b.config.Bucket, remote).Force(false).Call(ctx)
	if err == nil {
		return nil
	}
	var e *client.ErrorInfo
	if errors.As(err, &e) && e.Code == 614 {
		return b.VerifyDirect(ctx, key, in)
	}
	return archive.ErrUnavailable
}
func (b *kodoBackend) Discard(ctx context.Context, keys []string) error {
	ops := make([]string, len(keys))
	for i, key := range keys {
		ops[i] = b.bucket.Object(b.config.Prefix + "/" + key).Delete().String()
	}
	resp, err := b.batch(ctx, &apis.BatchOpsRequest{Operations: ops}, &apis.Options{OverwrittenBucketName: b.config.Bucket})
	if err != nil || resp == nil || len(resp.OperationResponses) != len(keys) {
		return archive.ErrUnavailable
	}
	for _, r := range resp.OperationResponses {
		if r.Code != 200 && r.Code != 612 && r.Code != 404 {
			return archive.ErrUnavailable
		}
	}
	return nil
}
