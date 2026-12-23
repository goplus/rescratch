// Package postgres 提供 Scheduler Core 的数据库事务、调度快照和派发预留。
package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

// Store 允许在已有事务内登记任务，后续受理检查和写事件可以复用同一事务。
type Store struct {
	DB interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	}
}

// RegisterTask 依靠唯一键仲裁并发提交。冲突后用新语句读取已提交行，避免同一条
// CTE 的快照看不到并发插入，也不通过无意义的 UPDATE 改写已受理任务。
func (s Store) RegisterTask(ctx context.Context, spec api.TaskSpec) (api.TaskRef, error) {
	var ref api.TaskRef
	var id uuid.UUID
	task, err := scheduler.PrepareTask(spec)
	if err != nil {
		return ref, &api.PermanentRejectError{Code: "INVALID_TASK", Cause: err}
	}
	spec = task.Spec
	if spec.EstimatedUsage == nil {
		spec.EstimatedUsage = api.ResourceVector{}
	}
	usage, err := json.Marshal(spec.EstimatedUsage)
	if err != nil {
		return ref, err
	}
	err = s.DB.QueryRowContext(ctx, `
        INSERT INTO scheduler.tasks
            (submitter, work_key, dedupe_key, task_type, input_digest, payload, group_id,
             expected_value, estimated_usage, estimated_duration_ms, eligible_at, due_at, expires_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
        ON CONFLICT (submitter, work_key) DO NOTHING
        RETURNING id`, spec.Submitter, spec.WorkKey, spec.DedupeKey, spec.TaskType, task.InputDigest, string(spec.Payload), spec.Group,
		spec.ExpectedValue, string(usage), spec.EstimatedDurationMS, spec.EligibleAt, spec.DueAt, spec.ExpiresAt).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		var stored string
		err = s.DB.QueryRowContext(ctx, `
            SELECT id,input_digest FROM scheduler.tasks WHERE submitter=$1 AND work_key=$2`,
			spec.Submitter, spec.WorkKey).Scan(&id, &stored)
		if err == nil && stored != task.InputDigest {
			return api.TaskRef{}, scheduler.ErrInputConflict
		}
		ref.Reused = true
	}
	if err != nil {
		return api.TaskRef{}, err
	}
	ref.TaskID = id.String()
	ref.WorkKey = spec.WorkKey
	return ref, nil
}

const selectTask = `
        SELECT id,submitter,work_key,dedupe_key,task_type,input_digest,payload,group_id,
               expected_value,estimated_usage,estimated_duration_ms,eligible_at,due_at,expires_at,
               status,created_at,updated_at,retry_at
        FROM scheduler.tasks`

func (s Store) Task(ctx context.Context, id string) (scheduler.Task, error) {
	return scanTask(s.DB.QueryRowContext(ctx, selectTask+` WHERE id=$1`, id))
}

func scanTask(row scanner) (scheduler.Task, error) {
	var t scheduler.Task
	var taskID uuid.UUID
	spec := &t.Spec
	var payload, usage []byte
	err := row.Scan(&taskID, &spec.Submitter, &spec.WorkKey, &spec.DedupeKey,
		&spec.TaskType, &t.InputDigest, &payload, &spec.Group, &spec.ExpectedValue, &usage,
		&spec.EstimatedDurationMS, &spec.EligibleAt, &spec.DueAt, &spec.ExpiresAt,
		&t.Status, &t.CreatedAt, &t.UpdatedAt, &t.RetryAt)
	if err != nil {
		return scheduler.Task{}, err
	}
	t.ID = taskID.String()
	spec.Payload = payload
	if err := json.Unmarshal(usage, &spec.EstimatedUsage); err != nil {
		return scheduler.Task{}, err
	}
	return t, nil
}
