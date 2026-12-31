package coreclient

import (
	"fmt"

	executorapi "github.com/goplus/rescratch/api/executor"
	d "github.com/goplus/rescratch/internal/discovery"
)

// payloadOut 将发现侧领域参数转换为 Executor 的中性契约类型。
func payloadOut(p d.Payload) (any, error) {
	switch p := p.(type) {
	case d.BatchPayload:
		out := executorapi.BatchPayload{}
		for _, member := range p.Members {
			item := executorapi.BatchItem{Key: string(member.WorkKey)}
			raw, err := payloadOut(member.Payload)
			if err != nil {
				return nil, err
			}
			switch v := raw.(type) {
			case executorapi.ArchivePayload:
				item.Archive = &v
			case executorapi.CommentsPayload:
				item.Comments = &v
			case executorapi.AssetCollectPayload:
				item.Asset = &v
			default:
				return nil, d.ErrConflict
			}
			out.Batch = append(out.Batch, item)
		}
		return out, nil
	case d.MetadataPayload:
		out := executorapi.MetadataPayload{CollectAvatar: p.CollectAvatar, ProjectIDs: projectIDsOut(p.ProjectIDs), RecoveryRef: recoveryOut(p.RecoveryRef)}
		if p.Range != nil {
			out.Range = &executorapi.IDRange{Low: executorapi.ProjectID(p.Range.Low), High: executorapi.ProjectID(p.Range.High)}
		}
		return out, nil
	case d.ArchivePayload:
		return executorapi.ArchivePayload{ProjectID: executorapi.ProjectID(p.ProjectID), VersionKey: executorapi.VersionKey(p.VersionKey), RecoveryRef: recoveryOut(p.RecoveryRef)}, nil
	case d.CommentsPayload:
		out := executorapi.CommentsPayload{ProjectID: executorapi.ProjectID(p.ProjectID), Stream: executorapi.CommentStream(p.Stream), Cursor: cursorOut(p.Cursor), PageSize: executorapi.Count(p.PageSize), StopAtCommentID: commentIDOut(p.StopAtCommentID), RecoveryRef: recoveryOut(p.RecoveryRef)}
		return out, nil
	case d.RepairPayload:
		return executorapi.AssetCollectPayload{Kind: executorapi.AssetProject, Project: &executorapi.RepairPayload{ProjectID: executorapi.ProjectID(p.ProjectID), VersionKey: executorapi.VersionKey(p.VersionKey), AssetMD5Ext: executorapi.AssetMD5Ext(p.AssetMD5Ext), RecoveryRef: recoveryOut(p.RecoveryRef)}}, nil
	case d.AvatarPayload:
		return executorapi.AssetCollectPayload{Kind: executorapi.AssetAvatar, Avatar: &executorapi.AvatarPayload{ProjectID: executorapi.ProjectID(p.ProjectID), UserID: p.UserID, Username: p.Username}}, nil
	default:
		return nil, fmt.Errorf("unsupported discovery task payload %T", p)
	}
}

func projectIDsOut(ids []d.ProjectID) []executorapi.ProjectID {
	if ids == nil {
		return nil
	}
	out := make([]executorapi.ProjectID, len(ids))
	for i, id := range ids {
		out[i] = executorapi.ProjectID(id)
	}
	return out
}

func recoveryOut(ref *d.RecoveryRef) *executorapi.RecoveryRef {
	if ref == nil {
		return nil
	}
	v := executorapi.RecoveryRef(*ref)
	return &v
}

func cursorOut(cursor *d.Cursor) *executorapi.Cursor {
	if cursor == nil {
		return nil
	}
	v := executorapi.Cursor(*cursor)
	return &v
}

func commentIDOut(id *d.CommentID) *executorapi.CommentID {
	if id == nil {
		return nil
	}
	v := executorapi.CommentID(*id)
	return &v
}

func resultPageIn(page executorapi.ResultPage) d.ResultPage {
	out := d.ResultPage{Version: d.FactsVersion(page.Version), TaskID: d.TaskID(page.TaskID), NextCursor: cursorInPage(page.NextCursor), Collection: collectionResultIn(page.Collection)}
	for _, r := range page.Results {
		out.Results = append(out.Results, d.ItemResult{Measured: itemUsageIn(r.Usage), Key: d.WorkKey(r.Key), ProjectID: d.ProjectID(r.ProjectID), Result: collectionResultIn(r.Result), ErrorCode: d.ErrorCode(r.ErrorCode)})
	}
	for _, item := range page.Items {
		out.Items = append(out.Items, metadataResultIn(item))
	}
	return out
}

func metadataResultIn(item executorapi.MetadataResult) d.MetadataResult {
	out := d.MetadataResult{Measured: itemUsageIn(item.Usage),
		ModifiedAt: item.ModifiedAt, SharedAt: item.SharedAt, ProjectID: d.ProjectID(item.ProjectID),
		ObservedAt: item.ObservedAt, Outcome: d.Outcome(item.Outcome), IndexedNew: item.IndexedNew,
		Changed: item.Changed, RetryAt: item.RetryAt,
	}
	if a := item.Avatar; a != nil {
		out.Avatar = &d.AvatarPayload{ProjectID: d.ProjectID(a.ProjectID), UserID: a.UserID, Username: a.Username}
	}
	if item.Snapshot != nil {
		out.Snapshot = &d.Observation{ObservationID: item.Snapshot.ObservationID, ObservedAt: item.Snapshot.ObservedAt,
			Metrics: d.Metrics{Views: countIn(item.Snapshot.Views), Loves: countIn(item.Snapshot.Loves), Favorites: countIn(item.Snapshot.Favorites)}}
	}
	out.ObservationRef = observationRefIn(item.ObservationRef)
	out.ReceiptRef = receiptRefIn(item.ReceiptRef)
	out.RecoveryRef = recoveryIn(item.RecoveryRef)
	out.ErrorCode = errorCodeInContract(item.ErrorCode)
	return out
}

func collectionResultIn(in *executorapi.CollectionResult) *d.CollectionResult {
	if in == nil {
		return nil
	}
	out := &d.CollectionResult{AvatarUserID: in.AvatarUserID, ProjectID: d.ProjectID(in.ProjectID), Receipt: receiptRefIn(in.Receipt), Recovery: recoveryIn(in.Recovery)}
	if in.Archive != nil {
		a := &d.ArchiveResult{Version: d.VersionID(in.Archive.Version), OnDemand: in.Archive.OnDemand, Complete: in.Archive.Complete, Errors: make(map[d.AssetMD5Ext]d.RepairReason, len(in.Archive.Errors))}
		for _, name := range in.Archive.Missing {
			a.Missing = append(a.Missing, d.AssetMD5Ext(name))
		}
		for name, reason := range in.Archive.Errors {
			a.Errors[d.AssetMD5Ext(name)] = d.RepairReason(reason)
		}
		out.Archive = a
	}
	if in.Comments != nil {
		c := &d.CommentPage{SampledAt: in.Comments.SampledAt, Read: d.Count(in.Comments.Read), Added: d.Count(in.Comments.Added), Duplicate: d.Count(in.Comments.Duplicate), Skipped: d.Count(in.Comments.Skipped), Head: commentIDIn(in.Comments.Head), Next: cursorInPage(in.Comments.Next), Finished: in.Comments.Finished, Stop: in.Comments.Stop}
		out.Comments = c
	}
	if in.Repair != nil {
		r := &d.RepairResult{Asset: d.AssetMD5Ext(in.Repair.Asset), Stored: in.Repair.Stored, Verified: in.Repair.Verified, Reason: d.RepairReason(in.Repair.Reason)}
		for _, ref := range in.Repair.References {
			r.References = append(r.References, d.RepairReference{ProjectID: d.ProjectID(ref.ProjectID), VersionID: d.VersionID(ref.VersionID), Resolved: ref.Resolved})
		}
		out.Repair = r
	}
	return out
}

func countIn(v *executorapi.Count) *d.Count {
	if v == nil {
		return nil
	}
	x := d.Count(*v)
	return &x
}

func observationRefIn(ref *executorapi.ObservationRef) *d.ObservationRef {
	if ref == nil {
		return nil
	}
	v := d.ObservationRef(*ref)
	return &v
}

func receiptRefIn(ref *executorapi.ReceiptRef) *d.ReceiptRef {
	if ref == nil {
		return nil
	}
	v := d.ReceiptRef(*ref)
	return &v
}

func recoveryIn(ref *executorapi.RecoveryRef) *d.RecoveryRef {
	if ref == nil {
		return nil
	}
	v := d.RecoveryRef(*ref)
	return &v
}

func errorCodeInContract(code *executorapi.ErrorCode) *d.ErrorCode {
	if code == nil {
		return nil
	}
	v := d.ErrorCode(*code)
	return &v
}

func commentIDIn(id *executorapi.CommentID) *d.CommentID {
	if id == nil {
		return nil
	}
	v := d.CommentID(*id)
	return &v
}

func cursorInPage(cursor *executorapi.Cursor) *d.Cursor {
	if cursor == nil {
		return nil
	}
	v := d.Cursor(*cursor)
	return &v
}

func itemUsageIn(v *executorapi.ItemUsage) *d.ItemUsage {
	if v == nil {
		return nil
	}
	return &d.ItemUsage{Usage: d.Usage{HTTPRequests: new(d.RequestCount(v.Requests)), DownloadBytes: new(d.ByteCount(v.Download)), UploadBytes: new(d.ByteCount(v.Upload)), WorkerMS: new(d.Milliseconds(v.WorkerMS))}, Duration: d.Milliseconds(v.DurationMS)}
}
