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
	got, err := c.CurrentArchives(ctx, map[d.ProjectID]time.Time{id: modified})
	return got[id], err
}

func (c ArchiveReader) CurrentArchives(ctx context.Context, modified map[d.ProjectID]time.Time) (map[d.ProjectID]*d.ArchiveResult, error) {
	ids := make([]int64, 0, len(modified))
	for id := range modified {
		ids = append(ids, int64(id))
	}
	states, err := c.Client.CurrentVersions(ctx, ids)
	if err != nil {
		return nil, err
	}
	results := make(map[d.ProjectID]*d.ArchiveResult)
	for _, state := range states {
		id := d.ProjectID(state.ProjectID)
		v := state.Current
		if v == nil || v.Modified == nil || !modified[id].Equal(*v.Modified) {
			continue
		}
		if !d.VersionID(v.VersionID).Valid() || v.Source.SHA256 != v.VersionID {
			return nil, d.ErrConflict
		}
		results[id], err = versionResult(v)
		if err != nil {
			return nil, err
		}
	}
	return results, nil
}
func versionResult(v *archive.Version) (*d.ArchiveResult, error) {
	result := &d.ArchiveResult{
		Version:  d.VersionID(v.VersionID),
		OnDemand: v.OnDemand, Complete: v.Complete,
		Errors: make(map[d.AssetMD5Ext]d.RepairReason),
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
	if result.OnDemand && !result.SourceReady() {
		return nil, d.ErrConflict
	}
	return result, nil
}
