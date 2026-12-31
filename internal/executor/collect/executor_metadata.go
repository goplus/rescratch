package collect

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/archive"
	d "github.com/goplus/rescratch/api/executor"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	"github.com/goplus/rescratch/internal/executor/upstream"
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
	parallel := len(p.ProjectIDs) > 1 && p.Range == nil && p.RecoveryRef == nil
	return x.runMetadata(ctx, count, parallel, func(ctx context.Context, i int, m *meter) error {
		if p.Range != nil {
			return x.metadataItem(ctx, p.Range.Low+d.ProjectID(i), p, m)
		}
		return x.metadataItem(ctx, p.ProjectIDs[i], p, m)
	})
}

// 每个派发保留原执行位，独立从节点共享池借用额外执行位。
func (x *execution) runMetadata(ctx context.Context, count int, parallel bool, run func(context.Context, int, *meter) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var mu sync.Mutex
	complete := func() error {
		mu.Lock()
		defer mu.Unlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		x.done++
		if x.done%100 == 0 || x.done == count {
			if err := x.save(ctx); err != nil {
				cancel(err)
				return err
			}
		}
		return nil
	}
	if !parallel || count < 2 || cap(x.w.refreshSlots) == 0 {
		for i := range count {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := run(ctx, i, &x.meter); err != nil {
				return err
			}
			if err := complete(); err != nil {
				return err
			}
		}
		return nil
	}

	work := func(i int, extra bool) {
		defer func() {
			if recover() != nil {
				cancel(executor.ErrInvalidResult)
			}
		}()
		start := time.Now()
		var m meter
		err := run(context.WithValue(ctx, meterKey{}, &m), i, &m)
		x.meter.requests.Add(m.requests.Load())
		x.meter.download.Add(m.download.Load())
		x.meter.upload.Add(m.upload.Load())
		if extra {
			x.meter.workers.Add(int64(time.Since(start)))
		}
		if err != nil {
			cancel(err)
			return
		}
		if err := complete(); err != nil {
			cancel(err)
		}
	}

	// 自身执行位从第 0 项开始。最后一项被领取后唤醒仍在等位的借用者。
	var next atomic.Int64
	drained := make(chan struct{})
	claim := func() int {
		i := int(next.Add(1))
		if i == count-1 {
			close(drained)
		}
		return i
	}
	// 每个列表只排一个借位请求，每个额外位只处理一项。
	var wg sync.WaitGroup
	slots := x.w.refreshSlots
	// 已借满整个池时不提前排队，归还后再与其他列表竞争。
	inFlight := make(chan struct{}, cap(slots))
	wg.Go(func() {
		for {
			inFlight <- struct{}{}
			select {
			case <-ctx.Done():
				return
			case <-drained:
				return
			case slots <- struct{}{}:
			}
			i := claim()
			if i >= count || ctx.Err() != nil {
				<-slots
				return
			}
			wg.Go(func() {
				defer func() {
					<-slots
					<-inFlight
				}()
				work(i, true)
			})
		}
	})
	for i := 0; i < count && ctx.Err() == nil; i = claim() {
		work(i, false)
	}
	wg.Wait()
	return context.Cause(ctx)
}

func (x *execution) metadataItem(ctx context.Context, id d.ProjectID, p handler.ProjectMetadataPayload, m *meter) error {
	saved, raw, err := x.beginItem(ctx, id, strconv.FormatInt(int64(id), 10))
	if err != nil {
		return err
	}
	var item d.MetadataResult
	if !saved {
		measured := m.measureItem()
		itemCtx, cancel := withBudget(ctx, x.w.projectDeadline())
		item, err = x.observeMetadata(itemCtx, id, raw, p)
		if item.Outcome != d.OutcomeSaved && errors.Is(context.Cause(itemCtx), errProjectBudgetExceeded) {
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
				item.RecoveryRef = new(d.RecoveryRef(*item.ObservationRef))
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
		if len(p.ProjectIDs) > 0 {
			item.Usage = measured()
		}
		if err = x.finishItem(ctx, id, status, item.Outcome, item.ReceiptRef, item); err != nil {
			return err
		}
	}
	// 单件任务的终态携带观察事实，断点恢复时沿用首次持久化的结果。
	if len(p.ProjectIDs) == 1 && p.Range == nil {
		if saved {
			var raw []byte
			if err := x.w.pg.DB.QueryRowContext(ctx, `SELECT result_detail FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2`, x.source, id).Scan(&raw); err != nil {
				return err
			}
			if err := json.Unmarshal(raw, &item); err != nil || item.ProjectID != id {
				return failure("INVALID_METADATA_RESULT")
			}
		}
		x.metadataResult = &item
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

// 补存复用原采样和发布身份。当前派发单独保存执行明细和用量。
// 找不到原采样时交回 Discovery 重新估算和发单，不能在零请求预算里重采。
func (x *execution) observeMetadata(ctx context.Context, id d.ProjectID, raw []byte, p handler.ProjectMetadataPayload) (d.MetadataResult, error) {
	ref := p.RecoveryRef
	if ref == nil {
		return x.publishObservation(ctx, id, raw, x.source, x.progress.TaskID, p.CollectAvatar)
	}
	missing := d.MetadataResult{ProjectID: id, Outcome: d.OutcomeUnknown, ErrorCode: new(d.ErrorCode("RECOVERY_UNAVAILABLE"))}
	var source uuid.UUID
	var task string
	err := x.w.pg.DB.QueryRowContext(ctx, `SELECT i.stage_input,i.run_id,r.task_id FROM sync.collection_run_results i
 JOIN sync.collection_runs r USING(run_id)
 WHERE i.project_id=$1 AND i.task_type=$2 AND i.outcome='save_failed'
	 AND i.stage_input IS NOT NULL AND r.task_id IS NOT NULL
 AND (i.result_detail->>'RecoveryRef'=$3 OR i.result_detail->>'ObservationRef'=$3)
 ORDER BY i.finished_at DESC, i.run_id DESC LIMIT 1`, id, x.kind, *ref).Scan(&raw, &source, &task)
	if errors.Is(err, sql.ErrNoRows) {
		return missing, nil
	}
	if err != nil {
		return d.MetadataResult{ProjectID: id}, err
	}
	return x.publishObservation(ctx, id, raw, source, task, p.CollectAvatar)
}

func (x *execution) publishObservation(ctx context.Context, id d.ProjectID, raw []byte, source uuid.UUID, task string, collectAvatar bool) (d.MetadataResult, error) {
	out := d.MetadataResult{ProjectID: id, Outcome: d.OutcomeUnknown}
	var observation observedProject
	if len(raw) > 0 {
		if json.Unmarshal(raw, &observation) != nil || observation.Sampled.IsZero() {
			return out, failure("INVALID_SAVED_OBSERVATION")
		}
	} else {
		meta, status, err := x.w.scratch.Metadata(ctx, upstream.RequestKey{Run: x.run, Project: int64(id)})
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
	operation := fmt.Sprintf("meta-%s-%d", source, id)
	out.ObservationRef = new(d.ObservationRef(operation))
	out.ObservedAt = &observation.Sampled
	// RepoID is retained only as the catalog receipt identity.
	repo := fmt.Sprintf("scratch-%d", id)
	pub := api.Publication{ObservedAt: observation.Sampled, RepoID: repo, Result: "gone", Status: observation.Status,
		Provenance: &api.Provenance{RunID: &source, TaskID: task}}
	if m := observation.Metadata; m != nil {
		pub.Result = "metadata"
		pub.Metadata = &m.Metadata
		pub.Metrics = &m.Stats
	}
	body, err := api.MarshalPublication(pub)
	if err != nil {
		return out, err
	}
	r, err := x.w.catalog.Publish(ctx, int64(id), operation, body)
	if err != nil {
		return out, err
	}
	if r.ProjectID != int64(id) || r.PublicationID != operation || r.RepoID != repo || r.Status != observation.Status ||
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
	if a := m.Author; collectAvatar && !r.MirrorImages && a.AvatarAvailable && a.ID != nil && *a.ID > 0 && a.Username != nil && strings.TrimSpace(*a.Username) != "" && x.w.discussionArchive != nil {
		author := api.Author{UserID: *a.ID, Username: *a.Username}
		state, err := x.w.discussionArchive.SaveAuthor(ctx, int64(id), author)
		if (err == nil && state.MissingAvatar) || api.IsUnavailable(err) {
			out.Avatar = &d.AvatarPayload{ProjectID: id, UserID: author.UserID, Username: author.Username}
		}
	}
	out.Outcome = d.OutcomeSaved
	return out, nil
}
