package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"strconv"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

// 原单重放沿用首次提交时间，调度时间可以早于重放窗口。
const replayWindow = 24 * time.Hour

func projectTask(kind string) bool {
	return kind == string(api.ProjectMetadata) || kind == "scratch.project.collect.v1"
}

type admissionTask struct {
	api.TaskSpec
	Digest    string `json:"digest"`
	ID        string `json:"id"`
	project   string
	submitted time.Time
}

func (s *site) prepareAdmission(r api.BatchSubmitRequest, item api.BatchSubmitTask) (admissionTask, string) {
	spec := api.TaskSpec{Submitter: s.submitter, WorkKey: item.WorkKey, DedupeKey: item.DedupeKey, TaskType: r.TaskType, Group: r.Group,
		Payload: item.Payload, ExpectedValue: item.ExpectedValue, EstimatedUsage: item.EstimatedUsage, EstimatedDurationMS: item.EstimatedDurationMS,
		EligibleAt: item.EligibleAt, DueAt: item.DueAt, ExpiresAt: item.ExpiresAt}
	if s.policy != nil {
		if err := s.policy.ValidateSpec(spec); err != nil {
			return admissionTask{}, validationRejectCode(err)
		}
	}
	task, err := scheduler.PrepareTask(spec)
	if err != nil {
		return admissionTask{}, "INVALID_TASK"
	}
	v := admissionTask{TaskSpec: task.Spec, Digest: task.InputDigest}
	v.submitted = spec.EligibleAt
	if item.SubmittedAt != nil {
		v.submitted = *item.SubmittedAt
	}
	if projectTask(r.TaskType) {
		var payload map[string]json.RawMessage
		var id int64
		if json.Unmarshal(spec.Payload, &payload) != nil || json.Unmarshal(payload["project_id"], &id) != nil || id <= 0 {
			return admissionTask{}, "INVALID_TASK"
		}
		v.project = strconv.FormatInt(id, 10)
	}
	return v, ""
}

type priorTask struct {
	id, digest string
	acked      bool
}

// 一次读取同键原单和跨组占用。只锁定准入事务，ACK 可以并发释放作品。
func (s *site) priorTasks(ctx context.Context, tx *sql.Tx, kind string, keys, projects []string) (map[string]priorTask, map[string]bool, error) {
	rows, err := tx.QueryContext(ctx, `
        SELECT work_key,id,input_digest,result_accepted_at IS NOT NULL,NULL::text
        FROM scheduler.tasks WHERE submitter=$1 AND work_key=ANY($2)
        UNION ALL
        SELECT work_key,id,input_digest,false,payload->>'project_id'
        FROM scheduler.tasks WHERE submitter=$1 AND task_type=$3 AND result_accepted_at IS NULL
            AND task_type IN ('scratch.project.metadata.v1','scratch.project.collect.v1')
            AND payload->>'project_id' IS NOT NULL AND payload->>'project_id'=ANY($4)`, s.submitter, pq.Array(keys), kind, pq.Array(projects))
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	prior := make(map[string]priorTask)
	busy := make(map[string]bool)
	for rows.Next() {
		var key string
		var project sql.NullString
		var old priorTask
		if err := rows.Scan(&key, &old.id, &old.digest, &old.acked, &project); err != nil {
			return nil, nil, err
		}
		if project.Valid {
			busy[project.String] = true
		} else {
			prior[key] = old
		}
	}
	return prior, busy, rows.Err()
}

func insertTasks(ctx context.Context, tx *sql.Tx, tasks []admissionTask) error {
	if len(tasks) == 0 {
		return nil
	}
	data, err := json.Marshal(tasks)
	if err != nil {
		return err
	}
	// json 保留 payload 的数值字面量，与 PrepareTask 的摘要一致。
	_, err = tx.ExecContext(ctx, `INSERT INTO scheduler.tasks
        (id,submitter,work_key,dedupe_key,task_type,input_digest,payload,group_id,expected_value,
            estimated_usage,estimated_duration_ms,eligible_at,due_at,expires_at)
        SELECT id,submitter,work_key,dedupe_key,task_type,digest,payload,"group",expected_value,
            coalesce(estimated_usage,'{}'::jsonb),estimated_duration_ms,eligible_at,due_at,expires_at
        FROM json_to_recordset($1::json) AS t(id uuid,submitter text,work_key text,dedupe_key text,
            task_type text,digest text,payload json,"group" text,expected_value bigint,estimated_usage jsonb,
            estimated_duration_ms bigint,eligible_at timestamptz,due_at timestamptz,expires_at timestamptz)`, string(data))
	return err
}

func (s *site) BatchSubmit(ctx context.Context, r api.BatchSubmitRequest) (api.BatchSubmitResponse, error) {
	var zero api.BatchSubmitResponse
	if err := r.Validate(); err != nil {
		return zero, err
	}
	out := api.BatchSubmitResponse{Group: r.Group, Items: make([]api.BatchSubmitItem, len(r.Items))}
	tasks := make([]admissionTask, len(r.Items))
	var keys, projects []string
	for i, v := range r.Items {
		item := &out.Items[i]
		item.WorkKey = v.WorkKey
		tasks[i], item.Code = s.prepareAdmission(r, v)
		if item.Code != "" {
			continue
		}
		keys = append(keys, v.WorkKey)
		if tasks[i].project != "" {
			projects = append(projects, tasks[i].project)
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	// 固定锁顺序。提交方保护跨组键，组锁保护不同提交方共享的队列容量。
	var now time.Time
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "scheduler.submit:"+s.submitter); err != nil {
		return zero, err
	}
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "scheduler.batch:"+r.Group); err != nil {
		return zero, err
	}
	remaining, bounded, err := s.queueCapacity(ctx, tx, r.Group)
	if err != nil {
		return zero, err
	}
	prior, busy, err := s.priorTasks(ctx, tx, r.TaskType, keys, projects)
	if err != nil {
		return zero, err
	}
	// 查重之后读取数据库时钟，避免与刚到期的 ACK 清理交错。
	if err = tx.QueryRowContext(ctx, `SELECT statement_timestamp()`).Scan(&now); err != nil {
		return zero, err
	}
	var accepted []admissionTask
	for i, v := range tasks {
		item := &out.Items[i]
		if r.Admission == "prefix" && i != out.AcceptedCount {
			item.Status, item.Code = "not_attempted", ""
			continue
		}
		old, exists := prior[item.WorkKey]
		switch {
		case item.Code != "":
			item.Status = "rejected"
			continue
		case exists && old.digest != v.Digest:
			item.Code = "INPUT_CONFLICT"
		case exists && old.acked:
			item.Status, item.TaskID = "already_acked", old.id
		case exists:
			item.Status, item.TaskID = "reused", old.id
		case v.submitted.Before(now.Add(-replayWindow)):
			item.Code = "REPLAY_EXPIRED"
		case r.Items[i].SubmittedAt != nil && v.submitted.After(now.Add(time.Minute)):
			item.Code = "INVALID_TASK"
		case busy[v.project]:
			item.Code, item.Retryable = "IN_FLIGHT", true
		case bounded && remaining <= 0:
			item.Code, item.Retryable = "QUEUE_FULL", true
		default:
			v.ID = uuid.NewString()
			accepted = append(accepted, v)
			item.TaskID, item.Status = v.ID, "accepted"
			if v.project != "" {
				busy[v.project] = true
			}
			if bounded {
				remaining--
			}
		}
		if item.Code != "" {
			item.Status = "rejected"
		}
		if item.Status == "accepted" || item.Status == "reused" {
			out.AcceptedCount++
		}
	}
	if err = insertTasks(ctx, tx, accepted); err != nil {
		return zero, err
	}
	if err = tx.Commit(); err != nil {
		return zero, err
	}
	if len(accepted) > 0 && s.notify != nil {
		s.notify(len(accepted))
	}
	if bounded {
		remaining = max(0, remaining)
		out.RemainingCapacity = &remaining
		if remaining == 0 {
			out.RetryAfterMS = 1000
		}
	}
	return out, nil
}
