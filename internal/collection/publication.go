package collection

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/model"
	"github.com/lib/pq"
)

type SnapshotPublisher struct {
	Postgres Postgres
	Archive  HTTPArchive
	repair   func(context.Context, model.SyncCommitPlan, []model.RepositoryFile, File) error
	// Write 在同一事务中写业务映射，返回本轮观察 ID。没有观察时返回 nil。
	Write func(context.Context, *sql.Tx, uuid.UUID, int64, Result, *string) (*int64, error)
}

type snapshotRequest struct {
	Mode           model.CommitMode       `json:"mode"`
	ExpectedHead   json.RawMessage        `json:"expectedHead,omitempty"`
	ParentCommitID json.RawMessage        `json:"parentCommitId,omitempty"`
	Files          []model.RepositoryFile `json:"files"`
}

type publicationTask struct {
	status     model.CollectionResultStatus
	generation int
	plan       model.SyncCommitPlan
}

func (p SnapshotPublisher) task(ctx context.Context, run uuid.UUID, project int64) (task publicationTask, err error) {
	var repo, operation sql.NullString
	err = p.Postgres.DB.QueryRowContext(ctx, `
		SELECT r.status,r.attempt_count,p.repo_id,p.operation_id,COALESCE(p.request,'null'),COALESCE(p.publication,'null')
		FROM mirror.collection_run_results r LEFT JOIN mirror.sync_commit_plans p USING (run_id,project_id)
		WHERE r.run_id=$1 AND r.project_id=$2`, run, project).
		Scan(&task.status, &task.generation, &repo, &operation, &task.plan.Request, &task.plan.Publication)
	task.plan.RunID, task.plan.ProjectID = run, project
	task.plan.RepoID, task.plan.OperationID = repo.String, operation.String
	return task, err
}

// Replay 在任何上游请求前处理已有计划或终态。
func (p SnapshotPublisher) Replay(ctx context.Context, run uuid.UUID, project int64) (bool, error) {
	task, err := p.task(ctx, run, project)
	if err != nil {
		return false, err
	}
	if task.status != model.CollectionResultCollecting {
		return true, nil
	}
	if task.plan.OperationID == "" {
		return false, nil
	}
	return true, p.submit(ctx, task.plan)
}

func (p SnapshotPublisher) Publish(ctx context.Context, run uuid.UUID, project int64, result Result) error {
	task, err := p.task(ctx, run, project)
	if err != nil || task.status != model.CollectionResultCollecting {
		return err
	}
	if task.plan.OperationID != "" {
		return p.submit(ctx, task.plan)
	}
	if result.Status != model.CollectionResultComplete && result.Status != model.CollectionResultPartial &&
		result.ErrorCode != "THUMBNAIL_UNAVAILABLE" {
		return p.finishWithRetry(ctx, run, project, result, nil)
	}

	request, existing, err := p.prepare(ctx, project, result)
	if err != nil {
		return err
	}
	if request == nil {
		return p.finishWithRetry(ctx, run, project, result, existing)
	}

	plan := task.plan
	plan.RepoID = result.RepoID
	plan.OperationID = run.String() + "-" + strconv.FormatInt(project, 10) + "-" + strconv.Itoa(task.generation)
	plan.Request, err = json.Marshal(request)
	if err != nil {
		return err
	}
	plan.Publication, err = json.Marshal(result)
	if err != nil {
		return err
	}
	// 必须等 PostgreSQL 确认计划已持久化，再向 Storage 发出提交。
	if err = retryPublication(ctx, transientPG, func() error { return p.save(ctx, plan) }); err != nil {
		return err
	}
	return p.submit(ctx, plan)
}

func (p SnapshotPublisher) prepare(ctx context.Context, project int64, result Result) (*snapshotRequest, *string, error) {
	var currentVersion, commit sql.NullString
	var observed sql.NullTime
	var archivedFiles []byte
	err := p.Postgres.DB.QueryRowContext(ctx, `
		SELECT o.version_id,o.observed_at,o.commit_id,c.files
		FROM mirror.observations o LEFT JOIN mirror.repository_commits c USING (repo_id,commit_id)
		WHERE o.project_id=$1 AND o.result='ok'
		ORDER BY o.observed_at DESC,o.observation_id DESC LIMIT 1`, project).
		Scan(&currentVersion, &observed, &commit, &archivedFiles)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, nil, err
	}
	files := make([]model.RepositoryFile, 0, len(result.Files))
	for _, file := range result.Files {
		files = append(files, model.RepositoryFile{Path: file.Path, SHA256: file.SHA256, Size: file.Size})
	}
	slices.SortFunc(files, func(a, b model.RepositoryFile) int {
		return cmp.Compare(a.Path, b.Path)
	})
	// PostgreSQL 的观察时间精度为微秒，同一时刻由新 observation_id 决定顺序。
	late := observed.Valid && result.ObservedAt.UTC().Round(time.Microsecond).Before(observed.Time)
	if result.ReuseSnapshot {
		// Discover 的快速路径携带其实际验证过的快照。
		if result.ReusedCommitID == "" {
			return nil, nil, errors.New("reused snapshot has no commit ID")
		}
		return nil, &result.ReusedCommitID, nil
	}
	if !late && currentVersion.String == result.Source.SHA256 && commit.Valid {
		var previous []model.RepositoryFile
		if err = json.Unmarshal(archivedFiles, &previous); err != nil {
			return nil, nil, err
		}
		if slices.Equal(previous, files) {
			return nil, &commit.String, nil
		}
	}
	head, err := p.Archive.mainHead(ctx, result.RepoID)
	if err != nil {
		return nil, nil, err
	}
	parent, err := json.Marshal(head)
	if err != nil {
		return nil, nil, err
	}
	if late {
		return &snapshotRequest{Mode: model.CommitModeDetached, ParentCommitID: parent, Files: files}, nil, nil
	}
	return &snapshotRequest{Mode: model.CommitModeMain, ExpectedHead: parent, Files: files}, nil, nil
}

func (p SnapshotPublisher) save(ctx context.Context, plan model.SyncCommitPlan) error {
	var operation string
	err := p.Postgres.DB.QueryRowContext(ctx, `
		INSERT INTO mirror.sync_commit_plans AS saved (run_id,project_id,repo_id,operation_id,request,publication)
		SELECT $1,$2,$3,$4,$5::jsonb,$6::jsonb FROM mirror.collection_run_results
		WHERE run_id=$1 AND project_id=$2 AND status='collecting' FOR UPDATE
		ON CONFLICT (run_id,project_id) DO UPDATE SET operation_id=saved.operation_id
		WHERE saved.operation_id=EXCLUDED.operation_id AND saved.repo_id=EXCLUDED.repo_id
		  AND saved.request=EXCLUDED.request AND saved.publication=EXCLUDED.publication
		RETURNING operation_id`, plan.RunID, plan.ProjectID, plan.RepoID, plan.OperationID,
		string(plan.Request), string(plan.Publication)).Scan(&operation)
	if errors.Is(err, sql.ErrNoRows) {
		return errors.New("task is no longer collecting or already has a different commit plan")
	}
	return err
}

func (p SnapshotPublisher) submit(ctx context.Context, plan model.SyncCommitPlan) error {
	var result Result
	if err := json.Unmarshal(plan.Publication, &result); err != nil {
		return fmt.Errorf("decode saved publication: %w", err)
	}
	files, digest, err := snapshotManifest(plan)
	if err != nil {
		return err
	}
	err = retryPublication(ctx, func(err error) bool {
		return errors.Is(err, errArchiveUnavailable) || transientPG(err)
	}, func() error {
		commit, err := p.Archive.commitSnapshot(ctx, plan, digest)
		if errors.Is(err, errSnapshotObjectRequired) && p.repair != nil {
			repairErr := retryPublication(ctx, func(err error) bool {
				return errors.Is(err, errArchiveUnavailable) || transientPG(err)
			}, func() error {
				return p.repair(ctx, plan, files, result.Source)
			})
			var pause *RetryAfterError
			if errors.As(repairErr, &pause) || ctx.Err() != nil || transientPG(repairErr) {
				return cmp.Or(repairErr, ctx.Err())
			}
			if repairErr != nil {
				return errSnapshotObjectRequired
			}
			// 补传只恢复计划中的对象，仍用原请求和 operationId 提交。
			commit, err = p.Archive.commitSnapshot(ctx, plan, digest)
		}
		if err != nil {
			return err
		}
		return p.finish(ctx, plan.RunID, plan.ProjectID, result, &commit)
	})
	var code string
	switch {
	case errors.Is(err, errSnapshotRefConflict):
		code = "REF_CONFLICT"
	case errors.Is(err, errSnapshotObjectRequired):
		code = "OBJECT_REQUIRED"
	default:
		return err
	}
	// Storage 已明确拒绝提交，可结算失败并继续原轮次。
	failed := Result{Status: model.CollectionResultFailed, ErrorCode: code,
		ObservedAt: result.ObservedAt, Modified: result.Modified, Metadata: result.Metadata, RepoID: result.RepoID}
	return p.finishWithRetry(ctx, plan.RunID, plan.ProjectID, failed, nil)
}

func (p SnapshotPublisher) finishWithRetry(ctx context.Context, run uuid.UUID, project int64, result Result, commit *string) error {
	return retryPublication(ctx, transientPG, func() error {
		return p.finish(ctx, run, project, result, commit)
	})
}

func (p SnapshotPublisher) finish(ctx context.Context, run uuid.UUID, project int64, result Result, commit *string) error {
	switch result.Status {
	case model.CollectionResultComplete, model.CollectionResultPartial, model.CollectionResultInaccessible, model.CollectionResultFailed:
	default:
		return errors.New("publication requires a terminal result")
	}
	tx, err := p.Postgres.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var status model.CollectionResultStatus
	err = tx.QueryRowContext(ctx, `
		SELECT status FROM mirror.collection_run_results WHERE run_id=$1 AND project_id=$2 FOR UPDATE`, run, project).Scan(&status)
	if err != nil || status != model.CollectionResultCollecting {
		return err
	}
	write := p.Write
	if write == nil {
		write = writePublication
	}
	observation, err := write(ctx, tx, run, project, result, commit)
	if err != nil {
		return err
	}
	if err := updatePendingSource(ctx, tx, project, result, commit); err != nil {
		return err
	}
	missing := result.Missing
	if missing == nil {
		missing = []model.MissingAsset{}
	}
	encoded, err := json.Marshal(missing)
	if err != nil {
		return err
	}
	var version *string
	if commit != nil {
		version = &result.Source.SHA256
	}
	_, err = tx.ExecContext(ctx, `
		UPDATE mirror.collection_run_results
		SET status=$3,observation_id=$4,version_id=$5,error_code=NULLIF($6,''),missing_asset_count=$7,missing_assets=$8,finished_at=NOW()
		WHERE run_id=$1 AND project_id=$2`, run, project, result.Status, observation, version, result.ErrorCode, len(missing), string(encoded))
	if err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM mirror.sync_commit_plans WHERE run_id=$1 AND project_id=$2", run, project); err != nil {
		return err
	}
	return tx.Commit()
}

func transientPG(err error) bool {
	var pg *pq.Error
	if errors.As(err, &pg) {
		switch pg.Code.Class() {
		case "08", "40", "53":
			return true
		}
		return pg.Code == "57P01" || pg.Code == "55P03"
	}
	return errors.Is(err, driver.ErrBadConn)
}

func retryPublication(ctx context.Context, retryable func(error) bool, operation func() error) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := operation()
		if err == nil || attempt == 2 || !retryable(err) {
			return err
		}
		timer := time.NewTimer(time.Duration(attempt+1) * 50 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}
