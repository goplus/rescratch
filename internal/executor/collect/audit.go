package collect

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
	"github.com/lib/pq"
)

// 每个 Worker 共享一个短窗口。调用方等待数据库确认，窗口结束后不保留后台协程。
type auditQueue struct {
	db      *sql.DB
	mu      sync.Mutex
	pending []auditEntry
	window  *time.Timer
}
type auditEntry struct {
	ctx     context.Context
	attempt scratch.RequestAttempt
	done    chan error
}

func (q *auditQueue) write(ctx context.Context, a scratch.RequestAttempt) error {
	entry := auditEntry{ctx, a, make(chan error, 1)}
	q.mu.Lock()
	q.pending = append(q.pending, entry)
	if len(q.pending) == 1 {
		first := entry.done
		q.window = time.AfterFunc(time.Millisecond, func() { q.flush(first) })
	}
	if len(q.pending) == 64 {
		q.window.Stop()
		batch := q.pending
		q.pending = nil
		q.window = nil
		q.mu.Unlock()
		q.commit(batch)
	} else {
		q.mu.Unlock()
	}
	return <-entry.done
}
func (q *auditQueue) flush(first chan error) {
	q.mu.Lock()
	if len(q.pending) == 0 || q.pending[0].done != first {
		q.mu.Unlock()
		return
	}
	batch := q.pending
	q.pending = nil
	q.window = nil
	q.mu.Unlock()
	q.commit(batch)
}
func (q *auditQueue) commit(entries []auditEntry) {
	var attempts []scratch.RequestAttempt
	var active []auditEntry
	for _, entry := range entries {
		if err := entry.ctx.Err(); err != nil {
			entry.done <- err
			continue
		}
		active = append(active, entry)
		attempts = append(attempts, entry.attempt)
	}
	if len(active) == 0 {
		return
	}
	err := insertAttempts(active[0].ctx, q.db, attempts)
	// 只有数据库明确拒绝整条语句时才拆开重试，连接中断无法确定提交状态。
	var pg *pq.Error
	split := len(active) > 1 && errors.As(err, &pg) && (pg.Code.Class() == "22" || pg.Code.Class() == "23")
	for _, entry := range active {
		result := err
		if split {
			result = insertAttempts(entry.ctx, q.db, []scratch.RequestAttempt{entry.attempt})
		}
		entry.done <- result
	}
}

func insertAttempts(ctx context.Context, db *sql.DB, attempts []scratch.RequestAttempt) error {
	var sqlText strings.Builder
	sqlText.WriteString(`INSERT INTO sync.request_attempts (run_id,project_id,endpoint_kind,target_identifier,requested_at,
 first_byte_ms,duration_ms,http_status,response_bytes,retry_number,error_code,cache_status,succeeded) VALUES `)
	args := make([]any, 0, len(attempts)*13)
	for i, a := range attempts {
		if i > 0 {
			sqlText.WriteByte(',')
		}
		sqlText.WriteByte('(')
		for j := 1; j <= 13; j++ {
			if j > 1 {
				sqlText.WriteByte(',')
			}
			fmt.Fprintf(&sqlText, "$%d", len(args)+j)
		}
		sqlText.WriteByte(')')
		args = append(args, a.RunID, a.ProjectID, a.EndpointKind, a.TargetIdentifier, a.RequestedAt, a.FirstByteMS, a.DurationMS, a.HTTPStatus, a.ResponseBytes, a.RetryNumber, a.ErrorCode, a.CacheStatus, a.Succeeded)
	}
	_, err := db.ExecContext(ctx, sqlText.String(), args...)
	return err
}
