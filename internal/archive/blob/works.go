package blob

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/source/scratch"
	kodo "github.com/qiniu/go-sdk/v7/storage"
	"github.com/qiniu/go-sdk/v7/storagev2/apis"
	"github.com/qiniu/go-sdk/v7/storagev2/apis/get_objects"
	"github.com/qiniu/go-sdk/v7/storagev2/objects"
)

func (b *kodoBackend) inspect(ctx context.Context, key string) (directInfo, error) {
	info, err := b.directQueue.Do(ctx, b.config.Prefix+"/"+key)
	if err != nil {
		return info, err
	}
	return info, info.err
}

func (b *kodoBackend) checkAsset(ctx context.Context, key, name string) error {
	info, err := b.inspect(ctx, key)
	if err != nil {
		return err
	}
	if info.size <= 0 {
		return archive.ErrHashMismatch
	}
	if info.md5 == "" {
		return b.checkHash(ctx, b.config.Prefix+"/"+key, "md5", name[:32], info.size)
	}
	if !strings.EqualFold(info.md5, name[:32]) {
		return archive.ErrHashMismatch
	}
	return nil
}

func (b *kodoBackend) removeTemp(ctx context.Context, key string) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = b.deleteWork(cleanup, b.config.Prefix+"/"+key)
}

func (b *kodoBackend) promote(ctx context.Context, tmp, key string) error {
	prefix := b.config.Prefix + "/"
	return b.moveWork(ctx, prefix+tmp, prefix+key)
}

// Fetch writes only to a private staging key. Move without force preserves a concurrent winner.
func (b *kodoBackend) Asset(ctx context.Context, name string, fetch bool) error {
	if !scratch.ValidMD5Ext(name) {
		return archive.ErrInvalidArgument
	}
	key := "assets/" + name
	err := b.checkAsset(ctx, key, name)
	if !fetch || !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	tmp := "assets/.pending/" + uuid.NewString()
	moved := false
	defer func() {
		if !moved {
			b.removeTemp(ctx, tmp)
		}
	}()
	_, err = b.fetch(ctx, &apis.FetchObjectRequest{FromUrl: "https://assets.scratch.mit.edu/internalapi/asset/" + name + "/get/", ToEntry: b.config.Bucket + ":" + b.config.Prefix + "/" + tmp}, nil)
	if err != nil {
		return archive.ErrUnavailable
	}
	if err = b.checkAsset(ctx, tmp, name); err != nil {
		return err
	}
	if err = b.promote(ctx, tmp, key); err != nil {
		return b.checkAsset(ctx, key, name)
	}
	moved = true
	return nil
}

// Keep the original .json keys for Scratch 3. Each suffix identifies the
// format of a historical version without a per-version database row.
var sourceSuffix = map[string]string{
	"scratch3_json": ".json", "scratch2_json": ".sb2.json",
	"scratch1_binary": ".sb", "sb2_zip": ".sb2",
}

func sourceKey(id int64, version, format string) string {
	return fmt.Sprintf("projects/%d/%s%s", id, version, sourceSuffix[format])
}

func splitSource(name string) (string, string) {
	if len(name) <= 64 || !api.ValidWorkVersion(name[:64]) {
		return "", ""
	}
	for format, suffix := range sourceSuffix {
		if name[64:] == suffix {
			return name[:64], format
		}
	}
	return "", ""
}

func stageKey(id int64, token string) string {
	return fmt.Sprintf("projects/%d/.pending/%s", id, token)
}

func (b *kodoBackend) PrepareSource(ctx context.Context, id int64, in api.SourceIntent) (api.UploadGrant, error) {
	err := b.VerifyDirect(ctx, sourceKey(id, in.Version, in.Format), api.UploadIntent{Size: in.Size, SHA256: in.Version})
	if err == nil {
		return api.UploadGrant{State: "stored"}, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return api.UploadGrant{}, err
	}
	token := uuid.NewString()
	g, err := b.Grant(ctx, stageKey(id, token), in.Size, time.Now().Add(10*time.Minute))
	g.ID, g.State = token, "upload"
	return g, err
}

func (b *kodoBackend) StoreSource(ctx context.Context, id int64, in api.WorkCommit) error {
	key := sourceKey(id, in.Version, in.Format)
	if in.Upload == "" {
		return b.verifyWork(ctx, key, in)
	}
	tmp := stageKey(id, in.Upload)
	if err := b.verifyWork(ctx, tmp, in); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return b.verifyWork(ctx, key, in)
		}
		return err
	}
	if err := b.promote(ctx, tmp, key); err != nil {
		if err = b.verifyWork(ctx, key, in); err != nil {
			return err
		}
		b.removeTemp(ctx, tmp)
		return nil
	}
	// The staging bytes were verified before the atomic move. Confirm the exact final key.
	info, err := b.inspect(ctx, key)
	if err != nil {
		return err
	}
	if info.size != in.Size {
		return archive.ErrHashMismatch
	}
	return nil
}

func (b *kodoBackend) Versions(ctx context.Context, id int64, marker string) (api.VersionPage, error) {
	prefix := fmt.Sprintf("%s/projects/%d/", b.config.Prefix, id)
	// Delimiter keeps metadata and temporary uploads out of the version scan.
	result, err := b.listWorks(ctx, &apis.GetObjectsRequest{Bucket: b.config.Bucket, Prefix: prefix, Delimiter: "/", Marker: marker, Limit: 100}, nil)
	if err != nil || result == nil {
		return api.VersionPage{}, archive.ErrUnavailable
	}
	page := api.VersionPage{Versions: []api.WorkVersion{}, Marker: result.Marker}
	for _, obj := range result.Items {
		name, ok := strings.CutPrefix(obj.Key, prefix)
		version, format := splitSource(name)
		if !ok || format == "" {
			continue
		}
		page.Versions = append(page.Versions, api.WorkVersion{Format: format, Version: version, Uploaded: time.Unix(0, obj.PutTime*100).UTC(), Size: obj.Size})
	}
	return page, nil
}

func (b *kodoBackend) Download(ctx context.Context, id int64, version string) (api.WorkFile, error) {
	prefix := fmt.Sprintf("%s/projects/%d/", b.config.Prefix, id)
	// The full digest narrows the list to one immutable source.
	result, err := b.listWorks(ctx, &apis.GetObjectsRequest{Bucket: b.config.Bucket, Prefix: prefix + version + ".", Limit: 100}, nil)
	if err != nil || result == nil || result.Marker != "" {
		return api.WorkFile{}, archive.ErrUnavailable
	}
	var format string
	var info get_objects.ListedObjectEntry
	for _, obj := range result.Items {
		v, candidate := splitSource(strings.TrimPrefix(obj.Key, prefix))
		if v != version {
			continue
		}
		if format != "" {
			return api.WorkFile{}, archive.ErrUnavailable
		}
		format, info = candidate, obj
	}
	if format == "" {
		return api.WorkFile{}, fs.ErrNotExist
	}
	key := sourceKey(id, version, format)
	if info.Status != int64(objects.EnabledStatus) || info.Size <= 0 || info.Size > 64<<20 {
		return api.WorkFile{}, archive.ErrUnavailable
	}
	if err := b.checkHash(ctx, b.config.Prefix+"/"+key, "sha256", version, info.Size); err != nil {
		return api.WorkFile{}, err
	}
	return api.WorkFile{Format: format, URL: b.signed(key), Size: info.Size, Uploaded: time.Unix(0, info.PutTime*100).UTC()}, nil
}

func (b *kodoBackend) signed(key string) string {
	return kodo.MakePrivateURLv2(b.credentials, b.config.HashDomain, b.config.Prefix+"/"+key, time.Now().Add(30*time.Minute).Unix())
}

func (b *kodoBackend) MirrorEnabled() bool { return b.config.AssetDomain != "" }
func (b *kodoBackend) ImageURL(kind string, id int64) (string, error) {
	if !b.MirrorEnabled() || id < 1 {
		return "", archive.ErrInvalidArgument
	}
	var key string
	switch kind {
	case "avatar":
		key = fmt.Sprintf("get_image/user/%d_90x90.png", id)
	case "thumbnail":
		key = fmt.Sprintf("get_image/project/%d_480x360.png", id)
	default:
		return "", archive.ErrInvalidArgument
	}
	return kodo.MakePrivateURLv2(b.credentials, b.config.HashDomain, key, time.Now().Add(5*time.Minute).Unix()), nil
}

func (b *kodoBackend) AssetFiles(ctx context.Context, names []string) (map[string]api.WorkFile, error) {
	keys := make([]string, len(names))
	for i, name := range names {
		if !scratch.ValidMD5Ext(name) {
			return nil, archive.ErrInvalidArgument
		}
		keys[i] = b.config.Prefix + "/assets/" + name
	}
	info, err := b.directStats(ctx, keys)
	if err != nil {
		return nil, err
	}
	out := map[string]api.WorkFile{}
	for i, f := range info {
		// Only previously verified main-bucket objects take precedence over the mirror.
		if b.MirrorEnabled() && (errors.Is(f.err, fs.ErrNotExist) || f.err == nil && f.md5 != "" && !strings.EqualFold(f.md5, names[i][:32])) {
			out[names[i]] = api.WorkFile{OnDemand: true, URL: kodo.MakePrivateURLv2(b.credentials, b.config.AssetDomain, names[i], time.Now().Add(30*time.Minute).Unix())}
			continue
		}
		if errors.Is(f.err, fs.ErrNotExist) {
			continue
		}
		if f.err != nil {
			return nil, f.err
		}
		name := names[i]
		if f.md5 != "" && !strings.EqualFold(f.md5, name[:32]) {
			continue
		}
		if f.md5 == "" {
			if err := b.checkHash(ctx, keys[i], "md5", name[:32], f.size); err != nil {
				return nil, err
			}
		}
		out[name] = api.WorkFile{Size: f.size, URL: b.signed("assets/" + name)}
	}
	return out, nil
}

func (b *kodoBackend) Sources(ctx context.Context, rows []api.Work) (map[int64]bool, error) {
	var keys []string
	var ids []int64
	for _, row := range rows {
		if row.Version != "" {
			keys = append(keys, b.config.Prefix+"/"+sourceKey(row.ID, row.Version, row.Format))
			ids = append(ids, row.ID)
		}
	}
	out := make(map[int64]bool, len(ids))
	if len(keys) == 0 {
		return out, nil
	}
	stats, err := b.directStats(ctx, keys)
	if err != nil {
		return nil, err
	}
	for i, info := range stats {
		if errors.Is(info.err, fs.ErrNotExist) {
			continue
		}
		if info.err != nil {
			return nil, info.err
		}
		out[ids[i]] = info.size > 0
	}
	return out, nil
}

func (b *kodoBackend) References(ctx context.Context, row api.Work, name string) (bool, error) {
	key := sourceKey(row.ID, row.Version, row.Format)
	info, err := b.inspect(ctx, key)
	if err != nil {
		return false, err
	}
	if info.size <= 0 || info.size > 64<<20 {
		return false, archive.ErrInvalidArgument
	}
	names, err := b.sourceAssets(ctx, key, row.Version, row.Format, info.size)
	return slices.Contains(names, name), err
}

// Only a changed version carries the full set. Unchanged versions submit
// missing names only, and the server uses its own committed missing set.
func (b *kodoBackend) verifyWork(ctx context.Context, key string, in api.WorkCommit) error {
	if in.Assets == nil {
		return b.VerifyDirect(ctx, key, api.UploadIntent{Size: in.Size, SHA256: in.Version})
	}
	names, err := b.sourceAssets(ctx, key, in.Version, in.Format, in.Size)
	if err != nil {
		return err
	}
	if !slices.Equal(names, in.Assets) {
		return archive.ErrInvalidArgument
	}
	return nil
}

func (b *kodoBackend) sourceAssets(ctx context.Context, key, v, format string, size int64) ([]string, error) {
	body, err := b.Open(ctx, key, size)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	raw, err := io.ReadAll(io.LimitReader(body, size+1))
	if err != nil {
		return nil, archive.ErrUnavailable
	}

	if int64(len(raw)) != size || fmt.Sprintf("%x", sha256.Sum256(raw)) != v {
		return nil, archive.ErrHashMismatch
	}
	actual, names, err := scratch.InspectSource(raw)
	if err != nil || actual != format || actual == "unknown" {
		return nil, archive.ErrInvalidArgument
	}
	return names, nil
}
