package blob

import (
	"context"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"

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

type directInfo struct {
	size int64
	md5  string
	err  error
}

func (b *kodoBackend) directStats(ctx context.Context, keys []string) ([]directInfo, error) {
	ops := make([]string, len(keys))
	for i, key := range keys {
		ops[i] = b.bucket.Object(key).Stat().String()
	}
	resp, err := b.batch(ctx, &apis.BatchOpsRequest{Operations: ops}, &apis.Options{OverwrittenBucketName: b.config.Bucket})
	if err != nil || resp == nil || len(resp.OperationResponses) != len(keys) {
		return nil, archive.ErrUnavailable
	}
	out := make([]directInfo, len(keys))
	for i, r := range resp.OperationResponses {
		switch r.Code {
		case 200:
			if r.Data.Status != int64(objects.EnabledStatus) || r.Data.Hash == "" || r.Data.Error != "" {
				out[i].err = archive.ErrUnavailable
				continue
			}
			out[i].size = r.Data.Size
			out[i].md5 = r.Data.Md5
		case 612, 404:
			out[i].err = fs.ErrNotExist
		default:
			out[i].err = archive.ErrUnavailable
		}
	}
	return out, nil
}
func (b *kodoBackend) VerifyDirect(ctx context.Context, key string, in api.UploadIntent) error {
	remote := b.config.Prefix + "/" + key
	info, err := b.directQueue.Do(ctx, remote)
	if err != nil {
		return err
	}
	if info.err != nil {
		return info.err
	}
	if info.size != in.Size {
		return archive.ErrHashMismatch
	}
	if in.MD5 != "" && info.md5 != "" && !strings.EqualFold(in.MD5, info.md5) {
		return archive.ErrHashMismatch
	}
	if err = b.checkHash(ctx, remote, "sha256", in.SHA256, in.Size); err != nil {
		return err
	}
	if in.MD5 != "" && info.md5 == "" {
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
