package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

var terminalTaskStatuses = map[api.TaskStatus]bool{
	api.TaskSucceeded: true,
	api.TaskFailed:    true,
	api.TaskCancelled: true,
	api.TaskExpired:   true,
}

// BatchSubmit 按任务逐项提交。单项冲突或容量不足只影响该项，数据库故障仍返回整批错误。
func (s *site) BatchSubmit(ctx context.Context, request api.BatchSubmitRequest) (api.BatchSubmitResponse, error) {
	if err := request.Validate(); err != nil {
		return api.BatchSubmitResponse{}, err
	}
	s.admissionMu.Lock()
	defer s.admissionMu.Unlock()
	response := api.BatchSubmitResponse{Group: request.Group, Items: make([]api.BatchSubmitItem, 0, len(request.Items))}
	duplicates := make(map[string]bool, len(request.Items))
	seenKeys := make(map[string]struct{}, len(request.Items))
	for _, item := range request.Items {
		if _, ok := seenKeys[item.WorkKey]; ok {
			duplicates[item.WorkKey] = true
		}
		seenKeys[item.WorkKey] = struct{}{}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return api.BatchSubmitResponse{}, err
	}
	defer tx.Rollback()
	// 用组级事务锁串行化容量检查和写入，避免并发批次同时看到同一剩余名额。
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "scheduler.batch:"+request.Group); err != nil {
		return api.BatchSubmitResponse{}, err
	}
	cap, bounded, err := s.queueCapacity(ctx, tx, request.Group)
	if err != nil {
		return api.BatchSubmitResponse{}, err
	}
	for _, itemSpec := range request.Items {
		item := api.BatchSubmitItem{WorkKey: itemSpec.WorkKey}
		if duplicates[itemSpec.WorkKey] {
			item.Status, item.Code, item.Retryable = "rejected", "INPUT_CONFLICT", false
			response.Items = append(response.Items, item)
			continue
		}
		spec := api.TaskSpec{
			Submitter: s.submitter, WorkKey: itemSpec.WorkKey, DedupeKey: itemSpec.DedupeKey,
			TaskType: request.TaskType, Group: request.Group, Payload: itemSpec.Payload,
			ExpectedValue: itemSpec.ExpectedValue, EstimatedUsage: itemSpec.EstimatedUsage,
			EstimatedDurationMS: itemSpec.EstimatedDurationMS, EligibleAt: itemSpec.EligibleAt,
			DueAt: itemSpec.DueAt, ExpiresAt: itemSpec.ExpiresAt,
		}
		// 先做完整输入校验，避免容量不足掩盖 INVALID_TASK。
		if s.policy != nil {
			if err := s.policy.ValidateSpec(spec); err != nil {
				item.Status, item.Code, item.Retryable = "rejected", validationRejectCode(err), false
				response.Items = append(response.Items, item)
				continue
			}
		}
		if _, err := scheduler.PrepareTask(spec); err != nil {
			item.Status, item.Code, item.Retryable = "rejected", "INVALID_TASK", false
			response.Items = append(response.Items, item)
			continue
		}
		// 重放必须优先于容量判断，满队列不能阻止同键复用。
		exists, err := taskExistsOn(ctx, tx, s.submitter, spec.WorkKey)
		if err != nil {
			return api.BatchSubmitResponse{}, err
		}
		if !exists {
			if bounded && cap <= 0 {
				item.Status, item.Code, item.Retryable = "rejected", "QUEUE_FULL", true
				response.Items = append(response.Items, item)
				continue
			}
		}
		ref, err := (Store{DB: tx}).RegisterTask(ctx, spec)
		if err == nil {
			item.TaskID = ref.TaskID
			if ref.Reused {
				item.Status = "reused"
			} else {
				item.Status = "accepted"
				if bounded {
					cap--
				}
			}
		} else {
			item.Status = "rejected"
			item.Code = batchRejectCode(err)
			item.Retryable = item.Code == "QUEUE_FULL" || item.Code == "TEMPORARY_ERROR"
			if item.Code == "TEMPORARY_ERROR" {
				return api.BatchSubmitResponse{}, err
			}
		}
		response.Items = append(response.Items, item)
	}
	if err := tx.Commit(); err != nil {
		return api.BatchSubmitResponse{}, err
	}
	remaining, retryAfterMS, err := s.capacitySnapshot(ctx, request.Group)
	if err != nil {
		return api.BatchSubmitResponse{}, err
	}
	response.RemainingCapacity, response.RetryAfterMS = remaining, retryAfterMS
	return response, nil
}

type rowQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func taskExistsOn(ctx context.Context, db rowQueryer, submitter, workKey string) (bool, error) {
	var exists bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM scheduler.tasks WHERE submitter=$1 AND work_key=$2)`, submitter, workKey).Scan(&exists)
	return exists, err
}

func batchRejectCode(err error) string {
	var reject *api.PermanentRejectError
	var full *api.QueueFullError
	switch {
	case errors.As(err, &reject):
		return reject.Code
	case errors.As(err, &full):
		return full.Code
	default:
		return "TEMPORARY_ERROR"
	}
}

func validationRejectCode(err error) string {
	switch {
	case errors.Is(err, scheduler.ErrUnknownGroup):
		return "UNKNOWN_GROUP"
	case errors.Is(err, scheduler.ErrUnknownTaskType):
		return "UNKNOWN_TASK_TYPE"
	default:
		return "INVALID_TASK"
	}
}

func (s *site) queueCapacity(ctx context.Context, db rowQueryer, group string) (int64, bool, error) {
	if s.policy == nil || s.policy.QueueCaps == nil {
		return 0, false, nil
	}
	cap, ok := s.policy.QueueCaps[group]
	if !ok || cap <= 0 {
		return 0, false, nil
	}
	var count int64
	err := db.QueryRowContext(ctx, `SELECT count(*) FROM scheduler.tasks
		WHERE group_id=$1 AND status IN ('queued','ready','leased','running')`, group).Scan(&count)
	return int64(cap) - count, true, err
}

func (s *site) capacitySnapshot(ctx context.Context, group string) (*int64, int64, error) {
	cap, bounded := int64(0), false
	if s.policy != nil && s.policy.QueueCaps != nil {
		if v, ok := s.policy.QueueCaps[group]; ok && v > 0 {
			cap, bounded = int64(v), true
		}
	}
	if !bounded {
		return nil, 0, nil
	}
	var count int64
	if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM scheduler.tasks
		WHERE group_id=$1 AND status IN ('queued','ready','leased','running')`, group).Scan(&count); err != nil {
		return nil, 0, err
	}
	remaining := cap - count
	if remaining < 0 {
		remaining = 0
	}
	if remaining == 0 {
		return &remaining, 1000, nil
	}
	return &remaining, 0, nil
}

// PullResults 只返回当前提交方尚未确认的终态任务，结果保存在任务行中，重启后仍可读取。
func (s *site) PullResults(ctx context.Context, request api.ResultsPullRequest) (api.ResultsPullResponse, error) {
	if request.Limit == 0 {
		request.Limit = 100
	}
	if err := request.Validate(); err != nil {
		return api.ResultsPullResponse{}, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,work_key,task_type,group_id,payload,status,finished_at,actual_usage,
		coalesce(result_ref,''),coalesce(error_code,''),result,duration_ms
		FROM scheduler.tasks
		WHERE submitter=$1 AND status IN ('succeeded','failed','cancelled','expired')
		  AND result_accepted_at IS NULL
		ORDER BY finished_at NULLS LAST,id LIMIT $2`, s.submitter, request.Limit)
	if err != nil {
		return api.ResultsPullResponse{}, err
	}
	defer rows.Close()
	response := api.ResultsPullResponse{Items: make([]api.TaskSnapshot, 0, request.Limit)}
	for rows.Next() {
		v, err := scanTaskSnapshot(rows)
		if err != nil {
			return api.ResultsPullResponse{}, err
		}
		response.Items = append(response.Items, v)
	}
	if err := rows.Err(); err != nil {
		return api.ResultsPullResponse{}, err
	}
	if len(response.Items) == 0 {
		response.NextPollAfterMS = 1000
	}
	return response, nil
}

// AckResults 在同一事务中确认并删除终态任务。进程内保留 ACK 结果，重复 ACK 可安全重放。
func (s *site) AckResults(ctx context.Context, request api.ResultsAckRequest) (api.ResultsAckResponse, error) {
	if err := request.Validate(); err != nil {
		return api.ResultsAckResponse{}, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return api.ResultsAckResponse{}, err
	}
	defer tx.Rollback()
	response := api.ResultsAckResponse{Items: make([]api.ResultsAckItem, 0, len(request.TaskIDs))}
	deleteKeys := make([]string, 0, len(request.TaskIDs))
	seen := make(map[string]bool, len(request.TaskIDs))
	for _, id := range request.TaskIDs {
		item := api.ResultsAckItem{TaskID: id}
		if err := validateID(id); err != nil {
			item.Status, item.Code = "rejected", "NOT_FOUND"
			response.Items = append(response.Items, item)
			continue
		}
		key := s.submitter + "\x00" + id
		if seen[id] {
			item.Status = "already_acked"
			response.Items = append(response.Items, item)
			continue
		}
		if s.ackCache != nil {
			if _, ok := s.ackCache.Load(key); ok {
				item.Status = "already_acked"
				response.Items = append(response.Items, item)
				seen[id] = true
				continue
			}
		}
		var status api.TaskStatus
		var accepted sql.NullTime
		err := tx.QueryRowContext(ctx, `SELECT status,result_accepted_at FROM scheduler.tasks
			WHERE submitter=$1 AND id=$2 FOR UPDATE`, s.submitter, id).Scan(&status, &accepted)
		if errors.Is(err, sql.ErrNoRows) {
			item.Status, item.Code = "rejected", "NOT_FOUND"
		} else if err != nil {
			return api.ResultsAckResponse{}, err
		} else if !terminalTaskStatuses[status] {
			item.Status, item.Code = "rejected", "NOT_TERMINAL"
		} else if accepted.Valid {
			item.Status = "already_acked"
		} else {
			if _, err = tx.ExecContext(ctx, `UPDATE scheduler.tasks
				SET result_accepted_at=statement_timestamp(),updated_at=statement_timestamp()
				WHERE submitter=$1 AND id=$2`, s.submitter, id); err != nil {
				return api.ResultsAckResponse{}, err
			}
			if _, err = tx.ExecContext(ctx, `DELETE FROM scheduler.tasks WHERE submitter=$1 AND id=$2`, s.submitter, id); err != nil {
				return api.ResultsAckResponse{}, err
			}
			item.Status = "acked"
			deleteKeys = append(deleteKeys, key)
		}
		seen[id] = true
		response.Items = append(response.Items, item)
	}
	if err := tx.Commit(); err != nil {
		return api.ResultsAckResponse{}, err
	}
	if s.ackCache != nil {
		for _, key := range deleteKeys {
			s.ackCache.Store(key, time.Now())
		}
	}
	return response, nil
}

type rowScanner interface{ Scan(...any) error }

func scanTaskSnapshot(row rowScanner) (api.TaskSnapshot, error) {
	var v api.TaskSnapshot
	var usage, result, payload []byte
	if err := row.Scan(&v.TaskID, &v.WorkKey, &v.TaskType, &v.Group, &payload, &v.Status, &v.OccurredAt, &usage, &v.ResultRef, &v.ErrorCode, &result, &v.ActualDurationMS); err != nil {
		return api.TaskSnapshot{}, err
	}
	v.Payload = json.RawMessage(payload)
	if usage != nil {
		if err := json.Unmarshal(usage, &v.ActualUsage); err != nil {
			return api.TaskSnapshot{}, err
		}
	}
	if result != nil {
		v.Facts = json.RawMessage(result)
	}
	return v, nil
}
