package collect

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	"github.com/goplus/rescratch/internal/sync/upstream"
)

// 元数据与源码分开采集。先冻结脱敏观察，发布应答丢失时原样重发，绝不重新生成观察时间。
type observedProject struct {
	Sampled  time.Time                  `json:"sampled"`
	Status   api.CollectionResultStatus `json:"status"`
	Metadata *upstream.MetadataSnapshot `json:"metadata,omitempty"`
}

func (x *execution) metadata(ctx context.Context, p handler.ProjectMetadataPayload) error {
	count := len(p.ProjectIDs)
	if p.Range != nil {
		count = int(p.Range.High-p.Range.Low) + 1
	}
	if _, err := x.w.pg.DB.ExecContext(ctx, `UPDATE sync.collection_runs SET configured_project_count=$2 WHERE dispatch_id=$1`, x.run, count); err != nil {
		return err
	}
	for i := range count {
		if err := ctx.Err(); err != nil {
			return err
		}
		var id d.ProjectID
		if p.Range != nil {
			id = p.Range.Low + d.ProjectID(i)
		} else {
			id = p.ProjectIDs[i]
		}
		saved, raw, err := x.beginItem(ctx, id, strconv.FormatInt(int64(id), 10))
		if err != nil {
			return err
		}
		if !saved {
			itemCtx, cancel := withBudget(ctx, x.w.collector.projectDeadline())
			item, err := x.observe(itemCtx, id, raw)
			if errors.Is(context.Cause(itemCtx), errProjectBudgetExceeded) {
				err = failure("COLLECTION_BUDGET_EXCEEDED")
			}
			cancel()
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil {
				item.ErrorCode = metadataErrorCode(err)
				if item.ObservationRef != nil {
					item.Outcome = d.OutcomeSaveFailed
				} else {
					item = d.MetadataResult{ProjectID: id, Outcome: d.OutcomeUnknown, ErrorCode: item.ErrorCode}
				}
			}
			if err = d.ValidateResults([]d.ProjectID{id}, []d.MetadataResult{item}); err != nil {
				return err
			}
			status := "complete"
			switch item.Outcome {
			case d.OutcomeInaccessible:
				status = "inaccessible"
			case d.OutcomeUnknown, d.OutcomeSaveFailed:
				status = "failed"
			}
			if err = x.finishItem(ctx, id, status, item.Outcome, item.ReceiptRef, item); err != nil {
				return err
			}
		}
		x.done++
		// 逐项结果已持久化，分段汇总审计用量，避免每个作品都重扫整批。
		if x.done%100 == 0 || x.done == count {
			if err = x.save(ctx); err != nil {
				return err
			}
		}
	}
	return nil
}

// metadataErrorCode 将单个作品的采集错误转换为发现侧可保存的稳定错误码。
// 单个作品失败只写入该作品并继续当前批次，结果表写入错误仍会终止任务。
func metadataErrorCode(err error) *d.ErrorCode {
	var failure *executor.Failure
	if errors.As(err, &failure) && failure.Code != "" {
		code := d.ErrorCode(failure.Code)
		return &code
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		code := d.ErrorCode("CANCELLED")
		return &code
	}
	code := d.ErrorCode("COLLECTION_UNAVAILABLE")
	return &code
}

func (x *execution) observe(ctx context.Context, id d.ProjectID, raw []byte) (d.MetadataResult, error) {
	out := d.MetadataResult{ProjectID: id, Outcome: d.OutcomeUnknown}
	var observation observedProject
	if len(raw) > 0 {
		if json.Unmarshal(raw, &observation) != nil || observation.Sampled.IsZero() {
			return out, failure("INVALID_SAVED_OBSERVATION")
		}
	} else {
		meta, status, err := x.w.collector.Scratch.Metadata(ctx, upstream.RequestKey{Run: x.run, Project: int64(id)})
		if err != nil {
			var upstreamFailure *upstream.Failure
			if errors.As(err, &upstreamFailure) {
				out.ErrorCode = new(d.ErrorCode(upstreamFailure.Code))
				return out, nil
			}
			return out, err
		}
		observation.Sampled = time.Now().UTC()
		observation.Status = status
		switch {
		case meta != nil:
			observation.Sampled = meta.ObservedAt
			observation.Status = api.CollectionResultMetadata
			if err := json.Unmarshal(meta.Snapshot, &observation.Metadata); err != nil {
				return out, err
			}
		case status != api.CollectionResultInaccessible:
			out.ErrorCode = new(d.ErrorCode("PUBLIC_STATUS_UNCONFIRMED"))
			return out, nil
		}
		if err := x.stage(ctx, id, observation); err != nil {
			return out, err
		}
	}
	operation := fmt.Sprintf("meta-%s-%d", x.source, id)
	out.ObservationRef = new(d.ObservationRef(operation))
	out.ObservedAt = &observation.Sampled
	state, err := x.w.catalog.State(ctx, int64(id))
	if err != nil {
		return out, err
	}
	pub := api.Publication{ObservedAt: observation.Sampled, RepoID: state.RepoID, Result: "gone", Status: observation.Status,
		Provenance: &api.Provenance{RunID: &x.source, TaskID: x.progress.TaskID}}
	if m := observation.Metadata; m != nil {
		pub.Result = "metadata"
		pub.Metadata = &m.Metadata
		pub.Metrics = &m.Stats
		data, err := json.Marshal(m)
		if err != nil {
			return out, err
		}
		if err = x.w.archive.EnsureRepo(ctx, state.RepoID); err != nil {
			return out, err
		}
		obj := objectOf(data)
		prev, found, err := x.w.archive.Check(ctx, state.RepoID, "sha256", obj.SHA256)
		if err != nil {
			return out, err
		}
		if !found || prev != obj {
			if err = x.w.archive.Put(ctx, state.RepoID, obj, "", data); err != nil {
				return out, err
			}
		}
		pub.RawMetadata = &obj
	}
	body, err := api.MarshalPublication(pub)
	if err != nil {
		return out, err
	}
	r, err := x.w.catalog.Publish(ctx, int64(id), operation, body)
	if err != nil {
		return out, err
	}
	if r.ProjectID != int64(id) || r.PublicationID != operation || r.RepoID != state.RepoID || r.Status != observation.Status ||
		r.VersionID != nil || r.CommitID != nil || r.FilesComplete != nil || len(r.MissingAssets) > 0 {
		return out, failure("INVALID_METADATA_RECEIPT")
	}
	out.ReceiptRef = new(d.ReceiptRef(operation))
	if observation.Status == api.CollectionResultInaccessible {
		out.ObservationRef = nil
		out.Outcome = d.OutcomeInaccessible
		return out, nil
	}
	m := observation.Metadata
	if m == nil || r.ObservationID == nil || *r.ObservationID <= 0 || r.IndexedNew == nil ||
		(r.ObservedModifiedAt != nil || m.History.Modified != nil) && !sameModified(r.ObservedModifiedAt, m.History.Modified) {
		return out, failure("INVALID_METADATA_RECEIPT")
	}
	out.Snapshot = &d.Observation{ObservationID: *r.ObservationID, ObservedAt: observation.Sampled, Metrics: d.Metrics{
		Views: (*d.Count)(m.Stats.Views), Loves: (*d.Count)(m.Stats.Loves), Favorites: (*d.Count)(m.Stats.Favorites)}}
	out.IndexedNew = r.IndexedNew
	out.ModifiedAt = m.History.Modified
	out.SharedAt = m.History.Shared
	out.Outcome = d.OutcomeSaved
	return out, nil
}
