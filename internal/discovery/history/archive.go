package history

import (
	"context"
	"time"

	"github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	d "github.com/goplus/rescratch/internal/discovery"
)

type ArchiveReader struct {
	Client archive.Client // 具备状态和对象查询权限的归档客户端
}

// CurrentArchive 返回 nil 表示需要按观察引用检查源码。查询失败时保留原目标。
func (c ArchiveReader) CurrentArchive(ctx context.Context, id d.ProjectID, modified time.Time) (*d.ArchiveResult, error) {
	client := c.Client
	state, err := client.State(ctx, int64(id))
	if err != nil {
		return nil, err
	}
	v := state.Current
	if v == nil || v.Modified == nil || !modified.Equal(*v.Modified) || v.Source.SHA256 == "" {
		return nil, nil
	}
	if !d.VersionID(v.VersionID).Valid() || v.Source.SHA256 != v.VersionID {
		return nil, d.ErrConflict
	}
	ok, err := client.Repository.HasObject(ctx, state.RepoID, v.Source.SHA256, v.Source.Size)
	if err != nil || !ok {
		return nil, err
	}
	result := &d.ArchiveResult{
		Version:  d.VersionID(v.VersionID),
		Complete: v.Complete,
		Errors:   make(map[d.AssetMD5Ext]d.RepairReason),
	}
	for _, a := range v.Assets {
		if a.Status == archivebase.VersionAssetStatusOK {
			continue
		}
		asset := d.AssetMD5Ext(a.MD5Ext)
		reason := d.RepairReason(a.Status)
		if asset == "" || !reason.Valid() || v.Complete {
			return nil, d.ErrConflict
		}
		result.Missing = append(result.Missing, asset)
		result.Errors[asset] = reason
	}
	return result, nil
}
