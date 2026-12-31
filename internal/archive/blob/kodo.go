package blob

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/batch"
	"github.com/qiniu/go-sdk/v7/auth"
	"github.com/qiniu/go-sdk/v7/client"
	kodo "github.com/qiniu/go-sdk/v7/storage"
	"github.com/qiniu/go-sdk/v7/storagev2/apis"
	"github.com/qiniu/go-sdk/v7/storagev2/http_client"
	"github.com/qiniu/go-sdk/v7/storagev2/objects"
	"github.com/qiniu/go-sdk/v7/storagev2/uploader"
	"github.com/qiniu/go-sdk/v7/storagev2/uptoken"
)

var (
	bucketPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)
	prefixPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*$`)
)

type KodoConfig struct {
	AssetBucket, AssetDomain  string
	OriginDomain, ImageDomain string
	Bucket                    string
	Region                    string
	Prefix                    string
}

type kodoBackend struct {
	listWorks   func(context.Context, *apis.GetObjectsRequest, *apis.Options) (*apis.GetObjectsResponse, error)
	moveWork    func(context.Context, string, string) error
	deleteWork  func(context.Context, string) error
	fetch       func(context.Context, *apis.FetchObjectRequest, *apis.Options) (*apis.FetchObjectResponse, error)
	directQueue *batch.Queue[string, directInfo]
	config      KodoConfig
	credentials *auth.Credentials
	upload      func(context.Context, string, *uploader.ObjectOptions, any) error
	get         func(string, string, *kodo.GetObjectInput) (*kodo.GetObjectOutput, error)
	batch       func(context.Context, *apis.BatchOpsRequest, *apis.Options) (*apis.BatchOpsResponse, error)
	bucket      *objects.Bucket
	stat        func(context.Context, string) (*objects.ObjectDetails, error)
}

func OpenKodo(cfg KodoConfig, accessKey, secretKey string) (archive.Backend, error) {
	backend, err := OpenWorkStorage(cfg, accessKey, secretKey)
	if err != nil {
		return nil, err
	}
	return backend, nil
}
func OpenWorkStorage(cfg KodoConfig, accessKey, secretKey string) (*kodoBackend, error) {
	if cfg.AssetBucket != "" || cfg.AssetDomain != "" || cfg.ImageDomain != "" {
		if !validDomain(cfg.AssetDomain) || !validDomain(cfg.ImageDomain) || !validDomain(cfg.OriginDomain) ||
			!bucketPattern.MatchString(cfg.AssetBucket) || cfg.Bucket == cfg.AssetBucket ||
			strings.EqualFold(cfg.OriginDomain, cfg.ImageDomain) || strings.EqualFold(cfg.ImageDomain, cfg.AssetDomain) || strings.EqualFold(cfg.OriginDomain, cfg.AssetDomain) {
			return nil, errors.New("mirror requires distinct Kodo buckets and HTTPS domains")
		}
	}
	region, known := kodo.GetRegionByID(kodo.RegionID(cfg.Region))
	if cfg.OriginDomain != "" && !validDomain(cfg.OriginDomain) || !bucketPattern.MatchString(cfg.Bucket) || !known || !prefixPattern.MatchString(cfg.Prefix) ||
		strings.TrimSpace(accessKey) == "" || strings.TrimSpace(secretKey) == "" {
		return nil, errors.New("Kodo requires a valid bucket, region, prefix and credentials")
	}
	credentials := auth.New(accessKey, secretKey)
	options := http_client.Options{Credentials: credentials, Regions: &region}
	uploads := uploader.NewUploadManager(&uploader.UploadManagerOptions{Options: options})
	downloader := kodo.NewBucketManager(credentials, &kodo.Config{UseHTTPS: true, Region: &region})
	bucket := objects.NewObjectsManager(&objects.ObjectsManagerOptions{
		Options: options,
	}).Bucket(cfg.Bucket)

	clientAPI := apis.NewStorage(&options)
	backend := &kodoBackend{
		listWorks: clientAPI.GetObjects,
		moveWork: func(ctx context.Context, from, to string) error {
			return bucket.Object(from).MoveTo(cfg.Bucket, to).Call(ctx)
		},
		deleteWork: func(ctx context.Context, key string) error { return bucket.Object(key).Delete().Call(ctx) },
		fetch:      clientAPI.FetchObject,
		batch:      clientAPI.BatchOps,
		bucket:     bucket, config: cfg, credentials: credentials,
		upload: uploads.UploadFile, get: downloader.Get,
		stat: func(ctx context.Context, key string) (*objects.ObjectDetails, error) {
			return bucket.Object(key).Stat().Call(ctx)
		},
	}
	backend.directQueue = batch.New(64, 2*time.Millisecond, backend.directStats)
	return backend, nil
}

func (b *kodoBackend) Close() error { return nil }

func (b *kodoBackend) Stage() (*os.File, func(), error) {
	file, err := os.CreateTemp("", "rescratch-kodo-upload-*")
	if err != nil {
		return nil, nil, err
	}
	return file, func() { _ = os.Remove(file.Name()) }, nil
}

func (b *kodoBackend) objectKey(key string) (string, error) {
	if !archive.ValidPath(key) {
		return "", archive.ErrInvalidArgument
	}
	return b.config.Prefix + "/" + key, nil
}

func (b *kodoBackend) Put(ctx context.Context, key, stagedFile string) error {
	key, err := b.objectKey(key)
	if err != nil {
		return err
	}
	// 凭证只允许写入一个完整对象键。同摘要修复需要允许覆盖该键。
	policy, err := uptoken.NewPutPolicyWithKey(b.config.Bucket, key, time.Now().Add(time.Hour))
	if err != nil {
		return err
	}
	var receipt kodo.PutRet
	err = b.upload(ctx, stagedFile, &uploader.ObjectOptions{
		BucketName:  b.config.Bucket,
		ObjectName:  &key,
		FileName:    path.Base(key),
		ContentType: "application/octet-stream",
		UpToken:     uptoken.NewSigner(policy, b.credentials),
	}, &receipt)
	if err != nil || receipt.Key != key || receipt.Hash == "" {
		return archive.ErrUnavailable
	}
	return nil
}

func (b *kodoBackend) Check(ctx context.Context, key string, size int64) error {
	key, err := b.objectKey(key)
	if err != nil {
		return err
	}
	details, err := b.stat(ctx, key)
	if err != nil {
		return kodoReadError(err)
	}
	if details.Status != objects.EnabledStatus {
		return archive.ErrUnavailable
	}
	if details.Size != size {
		return archive.ErrObjectSize
	}
	return nil
}

func (b *kodoBackend) Open(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
	remoteKey, err := b.objectKey(key)
	if err != nil {
		return nil, err
	}
	response, err := b.get(b.config.Bucket, remoteKey, &kodo.GetObjectInput{Context: ctx})
	if err != nil {
		if response != nil {
			_ = response.Close()
		}
		return nil, kodoReadError(err)
	}
	if response.ContentLength < 0 {
		err = b.Check(ctx, key, size)
	} else if response.ContentLength != size {
		err = archive.ErrObjectSize
	}
	if err != nil {
		_ = response.Close()
		return nil, err
	}
	return response, nil
}

func kodoReadError(err error) error {
	var serviceError *client.ErrorInfo
	if errors.As(err, &serviceError) && (serviceError.Code == 612 || serviceError.Code == 404) {
		return fs.ErrNotExist
	}
	// SDK 错误可能包含签名下载地址，服务层只返回稳定错误。
	return archive.ErrUnavailable
}

// 直接读取每项状态码，只有明确缺失的对象才允许转入补传。
func (b *kodoBackend) CheckBatch(ctx context.Context, targets []archive.ObjectCheckTarget) ([]error, error) {
	ops := make([]string, len(targets))
	for i, t := range targets {
		key, err := b.objectKey(t.Key)
		if err != nil {
			return nil, err
		}
		ops[i] = b.bucket.Object(key).Stat().String()
	}
	if len(ops) == 0 {
		return nil, nil
	}
	resp, err := b.batch(ctx, &apis.BatchOpsRequest{Operations: ops}, &apis.Options{OverwrittenBucketName: b.config.Bucket})
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || resp == nil || len(resp.OperationResponses) != len(ops) {
		return nil, archive.ErrUnavailable
	}
	results := make([]error, len(ops))
	for i, r := range resp.OperationResponses {
		switch r.Code {
		case 200:
			if r.Data.Status != int64(objects.EnabledStatus) || r.Data.Hash == "" || r.Data.Error != "" {
				results[i] = archive.ErrUnavailable
			} else if r.Data.Size != targets[i].Size {
				results[i] = archive.ErrObjectSize
			}
		case 612, 404:
			results[i] = fs.ErrNotExist
		default:
			results[i] = archive.ErrUnavailable
		}
	}
	return results, nil
}
