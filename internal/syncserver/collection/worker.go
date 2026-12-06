package collection

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/catalog"
)

type Catalog interface {
	State(context.Context, int64) (catalog.State, error)
	Publish(context.Context, int64, string, json.RawMessage) (catalog.Receipt, error)
}

type Worker struct {
	pg        Postgres
	archive   Archive
	catalog   Catalog
	collector Collector
}

func NewWorker(db *sql.DB, scratch Scratch, archive Archive, publications Catalog, metadataTTL time.Duration) *Worker {
	w := &Worker{pg: Postgres{DB: db, RetryBackoff: retryBackoff}, archive: archive, catalog: publications}
	scratch.Audit = w.pg.Audit
	scratch.RecordThrottle = w.pg.RecordThrottle
	w.collector = Collector{Scratch: scratch, Archive: archive, State: w.state, Publish: w.publish, MetadataTTL: metadataTTL, SetPhase: w.setPhase}
	return w
}

func (w *Worker) setPhase(ctx context.Context, run uuid.UUID, project int64, phase string) error {
	_, err := w.pg.DB.ExecContext(ctx, `UPDATE sync.collection_run_results SET phase=$3 WHERE run_id=$1 AND project_id=$2 AND status='collecting'`, run, project, phase)
	return err
}

// Run resumes a single running round. The caller holds the Sync executor lock for its duration.
func (w *Worker) Run(ctx context.Context, run uuid.UUID, capacity, workers int) error {
	var resume *time.Time
	err := w.pg.DB.QueryRowContext(ctx, `SELECT max((event->>'resume_at')::timestamptz)
 FROM sync.collection_runs, jsonb_array_elements(control_events) AS event
 WHERE run_id=$1 AND event->>'action'='pause'`, run).Scan(&resume)
	if err != nil {
		return err
	}
	if resume != nil && resume.After(time.Now()) {
		return &RetryAfterError{ResumeAt: *resume}
	}

	rows, err := w.pg.DB.QueryContext(ctx, `SELECT p.project_id FROM sync.sync_commit_plans p JOIN sync.collection_run_results r USING(run_id,project_id)
 WHERE p.run_id=$1 AND r.status IN ('pending','collecting') ORDER BY p.project_id`, run)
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
		err := w.replay(ctx, run, id)
		if err == nil {
			continue
		}
		var pause *RetryAfterError
		if errors.As(err, &pause) {
			return errors.Join(err, w.pg.recordPause(ctx, run, pause.ResumeAt))
		}
		// 重放没有领取步骤，单独累计尝试次数，保证预算用尽后能结算。
		if _, countErr := w.pg.DB.ExecContext(ctx, `UPDATE sync.collection_run_results
 SET attempt_count=attempt_count+1 WHERE run_id=$1 AND project_id=$2`, run, id); countErr != nil {
			return countErr
		}
		if settleErr := w.pg.settleTaskFailure(ctx, run, id, err); settleErr != nil {
			return settleErr
		}
	}
	// 有发布计划的任务按原计划重放；没有计划的在途任务按无进展时间回收。
	if err = w.recoverOrphans(ctx, run); err != nil {
		return err
	}
	return w.collector.RunRound(ctx, w.pg, run, capacity, workers)
}

// recoverOrphans 回收没有进展的在途任务：领取次数用尽的结算为 NO_PROGRESS，
// 其余退回收 pending 等待重领。有发布计划的任务只能按原计划重放，不在这里处理。
func (w *Worker) recoverOrphans(ctx context.Context, run uuid.UUID) error {
	if _, err := w.pg.DB.ExecContext(ctx, `UPDATE sync.collection_run_results r
 SET status='failed',phase=NULL,finished_at=now(),error_code='NO_PROGRESS'
 WHERE r.run_id=$1 AND r.status='collecting' AND r.attempt_count >= $2
  AND NOT EXISTS (SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=r.run_id AND p.project_id=r.project_id)
  AND coalesce((SELECT max(a.requested_at) FROM sync.request_attempts a
   WHERE a.run_id=r.run_id AND a.project_id=r.project_id), r.started_at) < now() - $3::interval`,
		run, maxNoProgressAttempts, noProgressWindow); err != nil {
		return err
	}
	_, err := w.pg.DB.ExecContext(ctx, `UPDATE sync.collection_run_results r SET status='pending',phase=NULL
 WHERE r.run_id=$1 AND r.status='collecting'
  AND NOT EXISTS (SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=r.run_id AND p.project_id=r.project_id)
  AND coalesce((SELECT max(a.requested_at) FROM sync.request_attempts a
   WHERE a.run_id=r.run_id AND a.project_id=r.project_id), r.started_at) < now() - $2::interval`,
		run, noProgressWindow)
	return err
}
