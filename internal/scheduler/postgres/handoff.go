package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

type rowQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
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
		WHERE group_id=$1 AND status IN ('queued','leased','running')`, group).Scan(&count)
	return int64(cap) - count, true, err
}

// PullResults 只返回当前提交方尚未确认的终态任务，结果保存在任务行中，重启后仍可读取。
func (s *site) PullResults(ctx context.Context, request api.ResultsPullRequest) (api.ResultsPullResponse, error) {
	if request.Limit == 0 {
		request.Limit = 100
	}
	if err := request.Validate(); err != nil {
		return api.ResultsPullResponse{}, err
	}
	// 每轮固定数据库时间上界，持续新增的结果不会阻止未确认项再次投递。
	s.resultMu.Lock()
	defer s.resultMu.Unlock()
	page, err := s.resultPage(ctx, request.Limit)
	if err == nil && len(page.Items) == 0 && s.afterID != "" {
		// 上一页之后的结果可能已被其他调用方确认，立即回绕一次。
		s.resetResults()
		return s.resultPage(ctx, request.Limit)
	}
	return page, err
}

func (s *site) resetResults() {
	s.afterTime, s.until, s.afterID = time.Time{}, time.Time{}, ""
}

func (s *site) resultPage(ctx context.Context, limit int) (api.ResultsPullResponse, error) {
	var upper any
	if s.afterID != "" {
		upper = s.until
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,work_key,task_type,group_id,payload,status,finished_at,actual_usage,
 coalesce(result_ref,''),coalesce(error_code,''),result,duration_ms,
 coalesce(finished_at,created_at),coalesce($5::timestamptz,statement_timestamp())
 FROM scheduler.tasks
 WHERE submitter=$1 AND status IN ('succeeded','failed','cancelled','expired')
 AND result_accepted_at IS NULL
 AND (coalesce(finished_at,created_at),id)>($3,coalesce(NULLIF($4,'')::uuid,'00000000-0000-0000-0000-000000000000'::uuid))
 AND coalesce(finished_at,created_at)<=coalesce($5::timestamptz,statement_timestamp())
 ORDER BY coalesce(finished_at,created_at),id LIMIT $2`, s.submitter, limit, s.afterTime, s.afterID, upper)
	if err != nil {
		return api.ResultsPullResponse{}, err
	}
	defer rows.Close()
	response := api.ResultsPullResponse{Items: make([]api.TaskSnapshot, 0, limit)}
	var last, until time.Time
	for rows.Next() {
		v, err := scanTaskSnapshot(rows, &last, &until)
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
	} else if len(response.Items) < limit {
		s.resetResults()
	} else {
		s.afterTime, s.until, s.afterID = last, until, response.Items[len(response.Items)-1].TaskID
	}
	return response, nil
}

// AckResults 按 ID 顺序锁定，整批一次更新。已确认行仅保留重放所需的身份与摘要等元数据。
func (s *site) AckResults(ctx context.Context, request api.ResultsAckRequest) (api.ResultsAckResponse, error) {
	var zero api.ResultsAckResponse
	if err := request.Validate(); err != nil {
		return zero, err
	}
	out := api.ResultsAckResponse{Items: make([]api.ResultsAckItem, len(request.TaskIDs))}
	var ids []string
	for i, id := range request.TaskIDs {
		out.Items[i] = api.ResultsAckItem{TaskID: id, Status: "rejected", Code: "NOT_FOUND"}
		if validateID(id) == nil {
			ids = append(ids, id)
		}
	}
	rows, err := s.db.QueryContext(ctx, `WITH locked AS MATERIALIZED (
        SELECT id,status,result_accepted_at FROM scheduler.tasks
        WHERE submitter=$1 AND id=ANY($2::uuid[]) ORDER BY id FOR UPDATE
    ), confirmed AS (
        UPDATE scheduler.tasks t SET result_accepted_at=clock_timestamp(),
            payload='{}',checkpoint=NULL,result=NULL,result_ref=NULL,error_message=NULL,
            estimated_usage='{}',actual_usage='{}'
        FROM locked l WHERE t.id=l.id AND l.result_accepted_at IS NULL
            AND l.status IN ('succeeded','failed','cancelled','expired')
        RETURNING t.id
    )
    SELECT l.id,l.result_accepted_at IS NOT NULL,c.id IS NOT NULL
        FROM locked l LEFT JOIN confirmed c USING(id)`, s.submitter, pq.Array(ids))
	if err != nil {
		return zero, err
	}
	defer rows.Close()
	results := make(map[string]api.ResultsAckItem)
	for rows.Next() {
		var id string
		var prior, acked bool
		if err := rows.Scan(&id, &prior, &acked); err != nil {
			return zero, err
		}
		item := api.ResultsAckItem{TaskID: id}
		switch {
		case prior:
			item.Status = "already_acked"
		case acked:
			item.Status = "acked"
		default:
			item.Status, item.Code = "rejected", "NOT_TERMINAL"
		}
		results[id] = item
	}
	if err := rows.Err(); err != nil {
		return zero, err
	}
	for i, id := range request.TaskIDs {
		if item, ok := results[strings.ToLower(id)]; ok {
			item.TaskID = id
			out.Items[i] = item
		}
	}
	return out, nil
}

// CleanupAcknowledged 限量回收。未来才可执行但提前取消的任务也需覆盖原单有效期。
func (c *Core) CleanupAcknowledged(ctx context.Context) error {
	c.pruneRequests(time.Now())
	_, err := c.db.ExecContext(ctx, `DELETE FROM scheduler.tasks WHERE id IN (
        SELECT id FROM scheduler.tasks WHERE result_accepted_at IS NOT NULL
            AND greatest(result_accepted_at,eligible_at)<statement_timestamp()-$1*interval '1 second'
        ORDER BY greatest(result_accepted_at,eligible_at),id LIMIT 10000 FOR UPDATE SKIP LOCKED)`, (replayWindow + time.Minute).Seconds())
	return err
}

type rowScanner interface{ Scan(...any) error }

func scanTaskSnapshot(row rowScanner, extra ...any) (api.TaskSnapshot, error) {
	var v api.TaskSnapshot
	var usage, result, payload []byte
	dest := []any{&v.TaskID, &v.WorkKey, &v.TaskType, &v.Group, &payload, &v.Status, &v.OccurredAt, &usage, &v.ResultRef, &v.ErrorCode, &result, &v.ActualDurationMS}
	if err := row.Scan(append(dest, extra...)...); err != nil {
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
