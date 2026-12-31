package collect

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	d "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	"github.com/goplus/rescratch/internal/executor/upstream"
)

// Operations 提供独立的派发任务入口。
func (w *Worker) Operations() handler.Operations {
	return handler.Operations{
		Batch: w.executeBatch,
		Metadata: func(ctx context.Context, p handler.ProjectMetadataPayload, progress executor.Progress) (executor.Result, error) {
			return w.execute(ctx, progress, api.ProjectMetadata, p.RecoveryRef, func(ctx context.Context, x *execution) error {
				return x.metadata(ctx, p)
			})
		},
		Archive: func(ctx context.Context, p handler.ProjectArchivePayload, progress executor.Progress) (executor.Result, error) {
			start := time.Now()
			timing := new(archiveTiming)
			ctx = context.WithValue(ctx, archiveTimingKey{}, timing)
			result, err := w.execute(ctx, progress, api.ProjectArchive, p.RecoveryRef, func(ctx context.Context, x *execution) error {
				return x.collection(ctx, p.ProjectID, string(p.VersionKey), func() (d.CollectionResult, error) { return x.archive(ctx, p) })
			})
			w.archiveStats.record(start, timing, err != nil)
			return result, err
		},
		Comments: func(ctx context.Context, p handler.CommentsPagePayload, progress executor.Progress) (executor.Result, error) {
			return w.execute(ctx, progress, api.CommentsPage, p.RecoveryRef, func(ctx context.Context, x *execution) error {
				page, err := pageOffset(p)
				if err != nil {
					return err
				}
				return x.collection(ctx, p.ProjectID, strconv.Itoa(page), func() (d.CollectionResult, error) { return x.comments(ctx, p, page) })
			})
		},
		Collect: func(ctx context.Context, p handler.AssetCollectPayload, progress executor.Progress) (executor.Result, error) {
			if p.Project != nil {
				return w.executeRepair(ctx, handler.AssetRepairPayload(*p.Project), progress, api.AssetCollect)
			}
			a := *p.Avatar
			return w.execute(ctx, progress, api.AssetCollect, nil, func(ctx context.Context, x *execution) error {
				key := fmt.Sprintf("avatar:%d", a.UserID)
				return x.collection(ctx, a.ProjectID, key, func() (d.CollectionResult, error) { return x.avatar(ctx, a) })
			})
		},
		Repair: func(ctx context.Context, p handler.AssetRepairPayload, progress executor.Progress) (executor.Result, error) {
			return w.executeRepair(ctx, p, progress, api.AssetRepair)
		},
	}
}

func (w *Worker) executeRepair(ctx context.Context, p handler.AssetRepairPayload, progress executor.Progress, kind api.TaskType) (executor.Result, error) {
	return w.execute(ctx, progress, kind, p.RecoveryRef, func(ctx context.Context, x *execution) error {
		return x.collection(ctx, p.ProjectID, string(p.VersionKey)+"/"+string(p.AssetMD5Ext), func() (d.CollectionResult, error) { return x.repair(ctx, p) })
	})
}

func (x *execution) avatar(ctx context.Context, a d.AvatarPayload) (d.CollectionResult, error) {
	out := d.CollectionResult{ProjectID: a.ProjectID, AvatarUserID: a.UserID}
	archive := x.w.discussionArchive
	if archive == nil {
		return out, failure("AUTHOR_UNAVAILABLE")
	}
	id := int64(a.ProjectID)
	author := archiveapi.Author{UserID: a.UserID, Username: a.Username}
	state, err := archive.SaveAuthor(ctx, id, author)
	if err != nil {
		return out, err
	}
	if state.MissingAvatar {
		author.Avatar, err = x.w.scratch.Avatar(ctx, upstream.RequestKey{Run: x.run, Project: id}, a.UserID)
		if err != nil {
			return out, err
		}
		state, err = archive.SaveAuthor(ctx, id, author)
		if err != nil {
			return out, err
		}
		if state.MissingAvatar {
			return out, retry("AVATAR_NOT_SAVED")
		}
	}
	out.Receipt = new(d.ReceiptRef(fmt.Sprintf("avatar:%d", a.UserID)))
	return out, nil
}

type meterKey struct{}
type meter struct {
	requests, download atomic.Int64
	upload             atomic.Int64 // 发往归档服务的请求体字节数，包含重传
	workers            atomic.Int64 // 并行素材处理的累计纳秒
}

// ArchiveTransport 包裹 Archive 和直传客户端，不将上游下载或节点心跳计入上传量。
type ArchiveTransport struct{ Base http.RoundTripper }
type meteredBody struct {
	io.ReadCloser
	count *atomic.Int64
}

func (b meteredBody) Read(buf []byte) (int, error) {
	n, err := b.ReadCloser.Read(buf)
	b.count.Add(int64(n))
	return n, err
}
func (t ArchiveTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	if m, _ := req.Context().Value(meterKey{}).(*meter); m != nil && req.Body != nil && req.Body != http.NoBody {
		req = req.Clone(req.Context())
		req.Body = meteredBody{req.Body, &m.upload}
	}
	return base.RoundTrip(req)
}

type execution struct {
	metadataResult *d.MetadataResult
	partial        bool
	member         string
	baseline       *[2]int64
	w              *Worker           // 只使用无状态采集操作
	run            uuid.UUID         // 本尝试的上游请求记账编号
	source         uuid.UUID         // 持久化逐项结果及发布计划的首个派发
	kind           api.TaskType      // 用于校验存储的明细
	progress       executor.Progress // 当前派发的回写入口
	step           int64             // 上一次成功持久化的断点版本
	done           int               // 本任务已完成项数
	started        time.Time         // 本次运行起点
	meter          meter             // 本尝试的追加读数
}

// 断点仅记录明细所属轮次及完成数，逐项结果自身才是恢复依据。
type executionCheckpoint struct {
	Source uuid.UUID `json:"source"`
	Done   int       `json:"done"`
}

func (w *Worker) execute(ctx context.Context, p executor.Progress, kind api.TaskType, recovery *d.RecoveryRef, fn func(context.Context, *execution) error) (executor.Result, error) {
	run, err := uuid.Parse(p.DispatchID)
	if err != nil || p.Save == nil {
		return executor.Result{}, executor.ErrInvalidDispatch
	}
	return w.runItems(ctx, p, kind, recovery, fn, run, false)
}

func (w *Worker) runItems(ctx context.Context, p executor.Progress, kind api.TaskType, recovery *d.RecoveryRef, fn func(context.Context, *execution) error, run uuid.UUID, batch bool) (executor.Result, error) {
	var err error
	x := &execution{w: w, run: run, source: run, kind: kind, progress: p, step: p.Previous.CheckpointVersion, started: time.Now()}
	if p.Previous.Checkpoint != nil {
		var cp executionCheckpoint
		if json.Unmarshal(p.Previous.Checkpoint, &cp) != nil || cp.Source == uuid.Nil || cp.Done < 0 {
			return executor.Result{}, failure("INVALID_CHECKPOINT")
		}
		x.source = cp.Source
	}
	// 各操作按自己的存储身份解释恢复引用，不把引用当作网络地址。
	if recovery != nil && len(strings.TrimSpace(string(*recovery))) == 0 {
		return executor.Result{}, failure("INVALID_RECOVERY_REF")
	}
	if x.source != x.run {
		var valid bool
		err = w.pg.DB.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sync.collection_runs a JOIN sync.collection_runs b
			ON a.task_id=b.task_id AND a.task_type=b.task_type AND a.input_digest=b.input_digest
			WHERE a.dispatch_id=$1 AND b.dispatch_id=$2 AND a.task_id=$3 AND a.task_type=$4)`, x.source, x.run, p.TaskID, kind).Scan(&valid)
		if err != nil {
			return executor.Result{}, err
		}
		if !valid {
			return executor.Result{}, failure("INVALID_CHECKPOINT")
		}
	}
	if batch || kind == api.ProjectMetadata {
		x.baseline = new([2]int64)
		if err = x.loadRequests(ctx, &x.baseline[0], &x.baseline[1]); err != nil {
			return executor.Result{}, err
		}
	}
	ctx = context.WithValue(ctx, meterKey{}, &x.meter)
	parent := ctx
	if !batch && w.ProjectBudget > 0 && kind != api.ProjectMetadata {
		var cancel context.CancelFunc
		ctx, cancel = withBudget(ctx, w.projectDeadline())
		defer cancel()
	}
	err = fn(ctx, x)
	if errors.Is(context.Cause(ctx), errProjectBudgetExceeded) {
		err = failure("COLLECTION_BUDGET_EXCEEDED")
	}
	x.baseline = nil // 终态仍按实际落库的审计完整复核。
	result, usageErr := x.result(parent)
	if usageErr != nil {
		return executor.Result{}, usageErr
	}
	if err != nil {
		if batch && x.partial {
			result.ResultRef = "partial/" + x.run.String()
		}
		return result, classifyExecution(err)
	}
	result.ResultRef = x.ref()
	if batch {
		result.ResultRef = "batch/" + x.source.String()
	}
	facts := struct {
		Version    int        `json:"version"`
		Count      int        `json:"count"`
		Outcome    d.Outcome  `json:"outcome,omitempty"`
		ObservedAt *time.Time `json:"observed_at,omitempty"`
	}{Version: 1, Count: x.done}
	if v := x.metadataResult; v != nil {
		facts.Outcome, facts.ObservedAt = v.Outcome, v.ObservedAt
	}
	result.Facts, err = json.Marshal(facts)
	if err != nil {
		return executor.Result{}, err
	}
	return result, nil
}

func failure(code string) error { return &executor.Failure{Code: code} }
func retry(code string) error {
	return &executor.Failure{Code: code, RetryAt: new(time.Now().UTC().Add(5 * time.Second))}
}
func classifyExecution(err error) error {
	var pause *upstream.RetryAfterError
	var transient *upstream.Failure
	var known *executor.Failure
	switch {
	case errors.As(err, &known), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return err
	case errors.As(err, &pause):
		return &executor.Failure{Code: "UPSTREAM_PAUSED", RetryAt: &pause.ResumeAt}
	case errors.As(err, &transient):
		return retry("UPSTREAM_UNAVAILABLE")
	case errors.Is(err, archiveapi.Permission), errors.Is(err, archiveapi.Authentication):
		return failure("ARCHIVE_PERMISSION_DENIED")
	case errors.Is(err, archiveapi.Conflict):
		return failure("ARCHIVE_REJECTED")
	default:
		return retry("COLLECTION_UNAVAILABLE")
	}
}

func (x *execution) ref() string { return "run/" + x.source.String() }

func (x *execution) loadRequests(ctx context.Context, requests, download *int64) error {
	return x.w.pg.DB.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(response_bytes),0) FROM sync.request_attempts WHERE run_id=$1`, x.run).Scan(requests, download)
}

// 只结算本派发的用量。重启后请求从审计表恢复，其他累计量从最后一份断点继续。
func (x *execution) result(ctx context.Context) (executor.Result, error) {
	var requests, download int64
	if x.baseline != nil {
		requests = x.baseline[0] + x.meter.requests.Load()
		download = x.baseline[1] + x.meter.download.Load()
	} else if err := x.loadRequests(ctx, &requests, &download); err != nil {
		return executor.Result{}, err
	}
	prev := x.progress.Previous
	elapsed := time.Since(x.started).Milliseconds()
	duration := elapsed
	if prev.ActualDurationMS != nil {
		duration += *prev.ActualDurationMS
	}
	checkpoint, _ := json.Marshal(executionCheckpoint{Source: x.source, Done: x.done})
	return executor.Result{
		ActualUsage: api.ResourceVector{api.HTTPRequests: requests, api.DownloadBytes: download,
			api.UploadBytes: prev.ActualUsage[api.UploadBytes] + x.meter.upload.Load(),
			api.WorkerMS:    prev.ActualUsage[api.WorkerMS] + elapsed + time.Duration(x.meter.workers.Load()).Milliseconds()},
		ActualDurationMS: &duration, Checkpoint: checkpoint, CheckpointVersion: x.step + 1,
	}, nil
}

func (x *execution) save(ctx context.Context) error {
	r, err := x.result(ctx)
	if err != nil {
		return err
	}
	if err = x.progress.Save(r); err != nil {
		return err
	}
	x.step++
	return nil
}

// beginItem 先写入逐项身份。已保存的明细直接复用，未完成时返回冻结的输入。
func (x *execution) beginItem(ctx context.Context, id d.ProjectID, key string) (bool, []byte, error) {
	db := x.w.pg.DB
	_, err := db.ExecContext(ctx, `INSERT INTO sync.collection_run_results
		(run_id,project_id,task_type,item_key,status,started_at,phase,phase_updated_at)
		VALUES($1,$2,$3,$4,'collecting',now(),'checking',now()) ON CONFLICT(run_id,project_id) DO NOTHING`, x.source, id, x.kind, key)
	if err != nil {
		return false, nil, err
	}
	var saved bool
	var raw []byte
	err = db.QueryRowContext(ctx, `SELECT result_detail IS NOT NULL,stage_input FROM sync.collection_run_results
		WHERE run_id=$1 AND project_id=$2 AND task_type=$3 AND item_key=$4`, x.source, id, x.kind, key).Scan(&saved, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil, failure("ITEM_IDENTITY_CONFLICT")
	}
	return saved, raw, err
}

func (x *execution) stage(ctx context.Context, id d.ProjectID, v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = x.w.pg.DB.ExecContext(ctx, `UPDATE sync.collection_run_results SET stage_input=$3 WHERE run_id=$1 AND project_id=$2 AND stage_input IS NULL`, x.source, id, string(raw))
	return err
}

func (x *execution) finishItem(ctx context.Context, id d.ProjectID, status string, outcome d.Outcome, receipt *d.ReceiptRef, item any) error {
	raw, err := json.Marshal(item)
	if err != nil {
		return err
	}
	var reference any
	if receipt != nil {
		reference = string(*receipt)
	}
	_, err = x.w.pg.DB.ExecContext(ctx, `UPDATE sync.collection_run_results SET
		status=CASE WHEN status IN ('collecting','pending') THEN $3 ELSE status END,
		finished_at=coalesce(finished_at,now()),result_detail=$4,outcome=$5,result_ref=$6,receipt_ref=$7,
        stage_input=CASE WHEN $5='save_failed' THEN stage_input END
		WHERE run_id=$1 AND project_id=$2 AND result_detail IS NULL`, x.source, id, status, string(raw), outcome, x.ref(), reference)
	return err
}

func (x *execution) collection(ctx context.Context, id d.ProjectID, key string, collect func() (d.CollectionResult, error)) error {
	saved, _, err := x.beginItem(ctx, id, key)
	if err != nil {
		return err
	}
	if !saved {
		item, err := collect()
		if err != nil {
			return err
		}
		if err = x.finishItem(ctx, id, "complete", d.OutcomeSaved, item.Receipt, item); err != nil {
			return err
		}
	}
	x.done = 1
	return x.save(ctx)
}

// ResultPage 只在 HTTP 层核对终态后调用，按作品主键续读，避免在 Core 的事件里嵌入整批结果。
func (w *Worker) ResultPage(ctx context.Context, run executor.Run, after int64, limit int) (d.ResultPage, error) {
	page := d.ResultPage{Version: 1, TaskID: d.TaskID(run.TaskID)}
	if run.Result.ResultRef == "" || after < 0 || limit < 1 || limit > 1000 {
		return page, executor.ErrInvalidResult
	}
	if attempt, ok := strings.CutPrefix(run.Result.ResultRef, "partial/"); ok {
		return w.batchPage(ctx, page, attempt, after, limit, true)
	}
	if source, ok := strings.CutPrefix(run.Result.ResultRef, "batch/"); ok {
		return w.batchPage(ctx, page, source, after, limit, false)
	}
	rows, err := w.pg.DB.QueryContext(ctx, `SELECT project_id,result_detail FROM sync.collection_run_results
		WHERE result_ref=$1 AND project_id>$2 AND result_version=1 ORDER BY project_id LIMIT $3`, run.Result.ResultRef, after, limit+1)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	var last int64
	for rows.Next() {
		var id int64
		var raw []byte
		if err := rows.Scan(&id, &raw); err != nil {
			return page, err
		}
		if len(page.Items) == limit {
			page.NextCursor = new(d.Cursor(strconv.FormatInt(last, 10)))
			break
		}
		if run.TaskType == api.ProjectMetadata {
			var v d.MetadataResult
			if json.Unmarshal(raw, &v) != nil || int64(v.ProjectID) != id {
				return page, executor.ErrInvalidResult
			}
			page.Items = append(page.Items, v)
		} else if page.Collection != nil || json.Unmarshal(raw, &page.Collection) != nil || page.Collection == nil || int64(page.Collection.ProjectID) != id {
			return page, executor.ErrInvalidResult
		}
		last = id
	}
	if err = rows.Err(); err != nil {
		return page, err
	}
	if last == 0 {
		return page, fmt.Errorf("%w: empty result page", executor.ErrInvalidResult)
	}
	return page, nil
}

func (x *execution) measureItem() func() *d.ItemUsage {
	return x.meter.measureItem()
}

// 并行成员各自持有计量器，差值只用于单项历史估算。
func (m *meter) measureItem() func() *d.ItemUsage {
	start := time.Now()
	r, down, up, work := m.requests.Load(), m.download.Load(), m.upload.Load(), m.workers.Load()
	return func() *d.ItemUsage {
		ms := time.Since(start).Milliseconds()
		return &d.ItemUsage{Requests: m.requests.Load() - r, Download: m.download.Load() - down, Upload: m.upload.Load() - up,
			WorkerMS: ms + time.Duration(m.workers.Load()-work).Milliseconds(), DurationMS: ms}
	}
}
