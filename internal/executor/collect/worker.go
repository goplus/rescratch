package collect

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
	"golang.org/x/sync/semaphore"
)

type Catalog interface {
	RepoID(context.Context, int64) (string, error)
	State(context.Context, int64) (archiveapi.State, error)
	Publish(context.Context, int64, string, json.RawMessage) (archiveapi.Receipt, error)
}

type Worker struct {
	DirectUploadMinBytes int64
	refreshSlots         chan struct{} // 节点共享的复访额外执行位，派发自身保留一位
	archiveStats         archiveWindow
	pg                   Postgres
	archive              Archive
	catalog              Catalog
	collector            Collector
	discussionArchive    discussionArchive
	discussionRun        uuid.UUID
	discussionBatch      *discussionBatch
	// ProjectBudget 是单个作品的时间上限，由 collection.project_time_budget 决定。
	ProjectBudget time.Duration
	// Checkers 限制旧轮次检查并发和常驻节点共享的额外元数据位。
	// AssetWorkers 限制节点下载并发，也是查重和上传的默认值。
	Checkers     int
	AssetWorkers int
	// 两个阶段独立限流。零值沿用 AssetWorkers。
	AssetCheckWorkers, AssetUploadWorkers int
	AssetBufferBytes                      int64
}

// SetDirectHTTPClient injects the transport used by direct storage uploads.
// A nil client keeps the package default for tests and legacy callers.
func (w *Worker) SetDirectHTTPClient(client *http.Client) {
	if w != nil {
		w.collector.directClient = client
	}
}

// ApplyExecutorLimits 将常驻执行器配置同步到采集器。
func (w *Worker) ApplyExecutorLimits(projectBudget time.Duration, assetWorkers int) {
	w.refreshSlots = make(chan struct{}, max(0, w.Checkers))
	w.ProjectBudget = projectBudget
	w.AssetWorkers = assetWorkers
	w.collector.ProjectBudget = projectBudget
	w.collector.AssetWorkers = assetWorkers
	n := w.collector.assetWorkerCount()
	slots := func(limit int) chan struct{} {
		if limit <= 0 {
			limit = n
		}
		return make(chan struct{}, limit)
	}
	w.collector.assetSlots = slots(n)
	w.collector.checkSlots = slots(w.AssetCheckWorkers)
	w.collector.uploadSlots = slots(w.AssetUploadWorkers)
	// 从发起下载到上传结束都持有名额，防止慢上传导致正文无限堆积。
	bodies := n
	if w.AssetUploadWorkers > 0 {
		bodies += cap(w.collector.uploadSlots)
	}
	w.collector.bodySlots = slots(bodies)
	w.collector.directMin = w.DirectUploadMinBytes
	w.collector.direct = nil
	if a, ok := w.archive.(uploadControl); ok && w.DirectUploadMinBytes > 0 {
		w.collector.direct = newUploadQueues(a)
	}
	w.collector.bodyBytes = nil
	if w.AssetBufferBytes > 0 {
		w.collector.bodyBytes = semaphore.NewWeighted(w.AssetBufferBytes)
	}
}

func NewWorker(db *sql.DB, client scratch.Config, archive Archive, publications Catalog, metadataTTL time.Duration) *Worker {
	w := &Worker{pg: Postgres{DB: db, audits: &auditQueue{db: db}, RetryBackoff: retryBackoff}, archive: archive, catalog: publications}
	w.discussionArchive, _ = archive.(discussionArchive)
	scratchClient := scratch.New(client, w.pg.Audit)
	scratchClient.RecordThrottle = w.pg.RecordThrottle
	w.collector = Collector{Scratch: scratchClient, Archive: archive, Planner: w, Publisher: w, MetadataTTL: metadataTTL, PhaseSetter: w}
	if archive != nil {
		w.collector.Archive = measuredArchive{archive}
	}
	return w
}

func (w *Worker) SetPhase(ctx context.Context, run uuid.UUID, project int64, phase string) error {
	_, err := w.pg.DB.ExecContext(ctx, `UPDATE sync.collection_run_results SET phase=$3,phase_updated_at=now() WHERE run_id=$1 AND project_id=$2 AND status='collecting'`, run, project, phase)
	return err
}

// Run resumes a single running round. The caller holds the Sync executor lock for its duration.
func (w *Worker) Run(ctx context.Context, run uuid.UUID, capacity, workers int) error {
	w.collector.ProjectBudget = w.ProjectBudget
	w.collector.Checkers = w.Checkers
	w.collector.AssetWorkers = w.AssetWorkers
	var resume *time.Time
	err := w.pg.DB.QueryRowContext(ctx, `SELECT max((event->>'resume_at')::timestamptz)
 FROM sync.collection_runs, jsonb_array_elements(control_events) AS event
 WHERE run_id=$1 AND event->>'action'='pause'`, run).Scan(&resume)
	if err != nil {
		return err
	}
	if resume != nil && resume.After(time.Now()) {
		return &scratch.RetryAfterError{ResumeAt: *resume}
	}

	if w.discussionArchive != nil {
		if w.discussionBatch == nil || w.discussionRun != run {
			w.discussionRun = run
			w.discussionBatch = &discussionBatch{authors: make(map[int64]*authorLookup)}
		}
		ctx = context.WithValue(ctx, discussionKey{}, discussionCollector{
			archive: w.discussionArchive, batch: w.discussionBatch, budget: w.ProjectBudget,
		})
	}
	rows, err := w.pg.DB.QueryContext(ctx, `SELECT p.project_id FROM sync.sync_commit_plans p JOIN sync.collection_run_results r USING(run_id,project_id)
 WHERE p.run_id=$1 AND r.status IN ('pending','collecting')
 AND (r.retry_after IS NULL OR r.retry_after <= now()) ORDER BY p.project_id`, run)
	if err != nil {
		return err
	}
	var pending []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		pending = append(pending, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, id := range pending {
		if _, err := w.pg.DB.ExecContext(ctx, `UPDATE sync.collection_run_results
 SET status='collecting',phase='publishing',phase_updated_at=now(),`+claimRetryStats+`,attempt_count=attempt_count+1
 WHERE run_id=$1 AND project_id=$2 AND status IN ('pending','collecting')`, run, id); err != nil {
			return err
		}
		taskCtx := context.WithValue(ctx, statsKey{}, new(stageStats))
		err := w.replay(taskCtx, run, id)
		if err == nil {
			continue
		}
		var pause *scratch.RetryAfterError
		if errors.As(err, &pause) {
			return errors.Join(err, w.pg.recordPause(ctx, run, pause.ResumeAt))
		}
		if settleErr := w.pg.settleTaskFailure(taskCtx, run, id, err); settleErr != nil {
			return settleErr
		}
	}
	// 有发布计划的任务按原计划重放；没有计划的在途任务按无进展时间回收。
	if err = w.recoverOrphans(ctx, run); err != nil {
		return err
	}
	err = w.collector.RunRound(ctx, w.pg, run, capacity, workers)
	if err == nil {
		w.discussionBatch = nil
	}
	return err
}

// 旧任务可能没有阶段时间，仍可用领取和请求完成时间判断进展。
func (w *Worker) recoverOrphans(ctx context.Context, run uuid.UUID) error {
	_, err := w.pg.DB.ExecContext(ctx, `UPDATE sync.collection_run_results r
 SET status=CASE WHEN r.attempt_count >= $2 THEN 'failed' ELSE 'pending' END,
     phase=CASE WHEN r.attempt_count >= $2 THEN r.phase END,retry_after=NULL,
     finished_at=CASE WHEN r.attempt_count >= $2 THEN now() END,
     error_code=CASE WHEN r.attempt_count >= $2 THEN 'NO_PROGRESS' END
 WHERE r.run_id=$1 AND r.status='collecting'
  AND NOT EXISTS (SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=r.run_id AND p.project_id=r.project_id)
  AND greatest(r.started_at, r.phase_updated_at, (
    SELECT max(a.requested_at + a.duration_ms * interval '1 millisecond') FROM sync.request_attempts a
    WHERE a.run_id=r.run_id AND a.project_id=r.project_id)) < now() - $3::interval`,
		run, maxNoProgressAttempts, noProgressWindow)
	return err
}
