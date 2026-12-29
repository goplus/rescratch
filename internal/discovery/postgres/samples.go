package postgres

import (
	"context"
	"database/sql"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func recordUsageSample(ctx context.Context, tx *sql.Tx, sub d.Submission, event d.InboxEvent, appliedAt time.Time, succeeded bool) error {
	if outcomeSuperseded(sub.Outcome) {
		return nil
	}
	if event.Facts.ActualUsage == nil || event.Facts.OccurredAt.IsZero() {
		return nil
	}
	if sub.TaskID == nil {
		return nil
	}
	var objects d.Count
	var mode d.ExecutionMode = d.ExecutionFetch
	var concurrency d.Count
	var band any
	switch inputs := sub.Estimate.Inputs.(type) {
	case d.ScanEstimateInputs:
		objects, mode, concurrency = inputs.Objects, inputs.Usage.ExecutionMode, inputs.Concurrency
		if inputs.Follow != nil {
			band = inputs.Follow.Band
		}
	case d.CollectionInputs:
		objects = 1
		if inputs.SaveOnly {
			mode = d.ExecutionSave
		}
	default:
		return nil
	}
	var download, upload, worker any
	if u := event.Facts.ActualUsage; u.DownloadBytes != nil {
		download = int64(*u.DownloadBytes)
	}
	if u := event.Facts.ActualUsage; u.UploadBytes != nil {
		upload = int64(*u.UploadBytes)
	}
	if u := event.Facts.ActualUsage; u.WorkerMS != nil {
		worker = int64(*u.WorkerMS)
	}
	var duration any
	if event.Facts.ActualDurationMS != nil {
		duration = int64(*event.Facts.ActualDurationMS)
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO discovery.usage_samples(task_id,group_name,execution_mode,save_only,objects,band,concurrency,occurred_at,applied_at,download_bytes,upload_bytes,worker_ms,duration_ms,succeeded)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
ON CONFLICT(task_id) DO UPDATE SET execution_mode=excluded.execution_mode,save_only=excluded.save_only,objects=excluded.objects,band=excluded.band,concurrency=excluded.concurrency,occurred_at=excluded.occurred_at,applied_at=excluded.applied_at,download_bytes=excluded.download_bytes,upload_bytes=excluded.upload_bytes,worker_ms=excluded.worker_ms,duration_ms=excluded.duration_ms,succeeded=excluded.succeeded,conflicted=false`,
		*sub.TaskID, sub.Spec.Group, mode, mode == d.ExecutionSave, objects, band, concurrency, event.Facts.OccurredAt, appliedAt,
		download, upload, worker, duration, succeeded)
	return err
}

func recordCollectionFact(ctx context.Context, tx *sql.Tx, sub d.Submission, event d.InboxEvent, fact collectionFacts, now time.Time) error {
	inputs, ok := sub.Estimate.Inputs.(d.CollectionInputs)
	if !ok || event.Facts.OccurredAt.IsZero() || sub.Target == nil {
		return nil
	}
	if sub.TaskID == nil {
		return nil
	}
	var project d.ProjectID
	if err := tx.QueryRowContext(ctx, `SELECT project_id FROM discovery.targets WHERE target_id=$1`, sub.Target.TargetID).Scan(&project); err != nil {
		return err
	}
	if fact.Result != nil && fact.Result.ProjectID != project {
		return d.ErrConflict
	}
	if outcomeSuperseded(sub.Outcome) {
		return nil
	}
	// 未确认的结果保留 NULL，避免扩大成功率的分母。
	collectionSucceeded := fact.Success
	if fact.Success != nil && event.TaskStatus != d.TaskSucceeded {
		collectionSucceeded = new(false)
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO discovery.collection_facts(task_id,group_name,project_id,occurred_at,applied_at,incremental,save_only,extension,reason,round,page,confirmed,success_count,total,saved,added,page_added,growth,from_at,to_at,succeeded)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21)
ON CONFLICT(task_id) DO UPDATE SET group_name=excluded.group_name,project_id=excluded.project_id,occurred_at=excluded.occurred_at,applied_at=excluded.applied_at,incremental=excluded.incremental,save_only=excluded.save_only,extension=excluded.extension,reason=excluded.reason,round=excluded.round,page=excluded.page,confirmed=excluded.confirmed,success_count=excluded.success_count,total=excluded.total,saved=excluded.saved,added=excluded.added,page_added=excluded.page_added,growth=excluded.growth,from_at=excluded.from_at,to_at=excluded.to_at,succeeded=excluded.succeeded,conflicted=false`,
		*sub.TaskID, sub.Spec.Group, project, event.Facts.OccurredAt, now, inputs.Incremental, inputs.SaveOnly, inputs.Extension, inputs.Reason, inputs.Round, inputs.Page,
		inputs.Confirmed, inputs.Success, inputs.Total, inputs.Saved, fact.Added, fact.PageAdded, inputs.Growth, fact.From, fact.To, collectionSucceeded)
	return err
}

func outcomeSuperseded(outcome *d.Outcome) bool {
	return outcome != nil && *outcome == d.OutcomeSuperseded
}
