package collect

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	api "github.com/goplus/rescratch/api/archive"
	d "github.com/goplus/rescratch/api/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

type archiveOperations interface {
	Receipt(context.Context, int64, string) (api.Receipt, error)
	AssetReference(context.Context, int64, string, string) (api.AssetReceipt, error)
	RepairAsset(context.Context, int64, string, string, api.Object) (api.AssetReceipt, error)
}

// 同一派发先查回执，再查发布计划。即使进程在远端发布成功后退出，也无需重抓源码。
func (x *execution) archive(ctx context.Context, p handler.ProjectArchivePayload) (d.CollectionResult, error) {
	out := d.CollectionResult{ProjectID: p.ProjectID}
	id := int64(p.ProjectID)
	var receipt []byte
	var planned bool
	var code string
	read := func() error {
		defer archiveTimer(ctx, "read_receipt")()
		return x.w.pg.DB.QueryRowContext(ctx, `SELECT receipt_json,coalesce(error_code,''),
			EXISTS(SELECT 1 FROM sync.sync_commit_plans WHERE run_id=$1 AND project_id=$2)
			FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, x.source, id).Scan(&receipt, &code, &planned)
	}
	if err := read(); err != nil {
		return out, err
	}
	if receipt == nil {
		switch {
		case code != "":
			return out, failure(code)
		case planned:
			if err := x.w.replay(ctx, x.source, id); err != nil {
				return out, err
			}
		default:
			if err := x.publishVersion(ctx, p); err != nil {
				return out, err
			}
		}
		if err := read(); err != nil {
			return out, err
		}
	}
	var r api.Receipt
	if len(receipt) == 0 && code != "" {
		return out, failure(code)
	}
	if len(receipt) == 0 && planned {
		return out, retry("PUBLICATION_UNCONFIRMED")
	}
	if json.Unmarshal(receipt, &r) != nil || r.ProjectID != id || r.PublicationID == "" || r.VersionID == nil ||
		!d.VersionID(*r.VersionID).Valid() || r.FilesComplete == nil || *r.FilesComplete != (len(r.MissingAssets) == 0) {
		return out, failure("INVALID_ARCHIVE_RECEIPT")
	}
	a := &d.ArchiveResult{Version: d.VersionID(*r.VersionID), Complete: *r.FilesComplete, Errors: make(map[d.AssetMD5Ext]d.RepairReason)}
	for _, m := range r.MissingAssets {
		name := d.AssetMD5Ext(m.MD5Ext)
		a.Missing = append(a.Missing, name)
		a.Errors[name] = d.RepairReason(m.Reason)
	}
	out.Archive = a
	out.Receipt = new(d.ReceiptRef(r.PublicationID))
	return out, nil
}

func (x *execution) publishVersion(ctx context.Context, p handler.ProjectArchivePayload) error {
	id := int64(p.ProjectID)
	observation, byObservation := strings.CutPrefix(string(p.VersionKey), "obs:")
	var original api.Receipt
	if byObservation {
		catalog, ok := x.w.catalog.(archiveOperations)
		if !ok {
			return failure("OBSERVATION_UNAVAILABLE")
		}
		stop := archiveTimer(ctx, "observation")
		r, err := catalog.Receipt(ctx, id, observation)
		stop()
		if err != nil {
			return err
		}
		if r.Status != api.CollectionResultMetadata || r.ObservationID == nil {
			return failure("UNVERIFIABLE_OBSERVATION")
		}
		original = r
	}
	c := x.w.collector
	result, meta, state, err := c.Check(ctx, x.run, ProjectTask{ProjectID: id})
	if err != nil {
		return err
	}
	if byObservation && original.ObservedModifiedAt != nil && !sameModified(result.Modified, original.ObservedModifiedAt) {
		return failure("OBSERVATION_CHANGED")
	}
	if meta != nil {
		if err = c.collect(ctx, scratch.RequestKey{Run: x.run, Project: id}, meta, state, &result); err != nil {
			return err
		}
	}
	if result.Source.SHA256 == "" || (result.Status != api.CollectionResultComplete && result.Status != api.CollectionResultPartial && result.ErrorCode != "THUMBNAIL_UNAVAILABLE") {
		if result.KeepPendingSource && result.Source.SHA256 != "" {
			if err := x.w.PublishWithAttempt(ctx, x.source, x.run, x.progress.TaskID, id, result); err != nil {
				return err
			}
		}
		if result.ErrorCode != "" {
			return failure(result.ErrorCode)
		}
		return failure("SOURCE_UNAVAILABLE")
	}
	if byObservation {
		// 源码下载可能因旧令牌失效刷新元数据。发布前再核对一次，不能把新版本冒充旧观察。
		if original.ObservedModifiedAt != nil && !sameModified(result.Modified, original.ObservedModifiedAt) {
			return failure("OBSERVATION_CHANGED")
		}
		if !result.ReuseSnapshot {
			stop := archiveTimer(ctx, "metadata_recheck")
			fresh, _, err := c.Scratch.Metadata(scratch.WithMeasure(ctx, measure), scratch.RequestKey{Run: x.run, Project: id})
			stop()
			if err != nil {
				return err
			}
			if fresh == nil || original.ObservedModifiedAt != nil && !sameModified(fresh.Modified, original.ObservedModifiedAt) {
				return failure("OBSERVATION_CHANGED")
			}
		}
	} else if result.Source.SHA256 != string(p.VersionKey) {
		return failure("VERSION_CHANGED")
	}
	return x.w.PublishWithAttempt(ctx, x.source, x.run, x.progress.TaskID, id, result)
}

// 只修复已经属于指定版本的素材。处理器不会创建另一张归档任务，也不会改写作品的上游观察时间。
func (x *execution) repair(ctx context.Context, p handler.AssetRepairPayload) (d.CollectionResult, error) {
	out := d.CollectionResult{ProjectID: p.ProjectID}
	catalog, ok := x.w.catalog.(archiveOperations)
	if !ok {
		return out, failure("REPAIR_UNAVAILABLE")
	}
	id, version, name := int64(p.ProjectID), string(p.VersionKey), string(p.AssetMD5Ext)
	ref, err := catalog.AssetReference(ctx, id, version, name)
	if err != nil {
		if errors.Is(err, api.Conflict) {
			return out, failure("ASSET_NOT_REFERENCED")
		}
		return out, err
	}
	if p.RecoveryRef != nil && ref.Object != nil {
		stored, verified := true, true
		out.Receipt = new(d.ReceiptRef(fmt.Sprintf("asset/%s/%s", name, ref.Object.SHA256)))
		out.Repair = &d.RepairResult{
			Asset: p.AssetMD5Ext, Stored: &stored, Verified: &verified,
			References: []d.RepairReference{{ProjectID: p.ProjectID, VersionID: d.VersionID(p.VersionKey), Resolved: true}},
		}
		return out, nil
	}
	obj, missing, err := x.w.collector.asset(ctx, scratch.RequestKey{Run: x.run, Project: id}, ref.RepoID, name, ref.Object)
	if err != nil {
		return out, err
	}
	if obj.SHA256 == "" {
		if missing == "" {
			return out, retry("ASSET_UNCONFIRMED")
		}
		out.Repair = &d.RepairResult{Asset: p.AssetMD5Ext, Stored: new(false), Verified: new(false), Reason: d.RepairReason(missing), References: []d.RepairReference{{ProjectID: p.ProjectID, VersionID: d.VersionID(p.VersionKey), Resolved: false}}}
		return out, nil
	}
	r, err := catalog.RepairAsset(ctx, id, version, name, obj)
	if err != nil {
		return out, err
	}
	if r.Object == nil || *r.Object != obj || r.RepoID != ref.RepoID {
		return out, failure("INVALID_REPAIR_RECEIPT")
	}
	out.Receipt = new(d.ReceiptRef(fmt.Sprintf("asset/%s/%s", name, obj.SHA256)))
	stored := true
	verified := r.Object != nil
	out.Repair = &d.RepairResult{Asset: p.AssetMD5Ext, Stored: &stored, Verified: &verified, References: []d.RepairReference{{ProjectID: p.ProjectID, VersionID: d.VersionID(p.VersionKey), Resolved: verified}}}
	return out, nil
}
