package syncserver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
)

type RunWorker interface {
	Run(context.Context, uuid.UUID, int, int) error
}

// ServeWorker picks up persisted runs after a process restart. Separate Sync instances
// may serve reads and submissions; only the session holding the lock drives a run.
func (s Service) ServeWorker(ctx context.Context, worker RunWorker) {
	for ctx.Err() == nil {
		progress, err := s.drive(ctx, worker)
		delay := time.Second
		if err != nil && ctx.Err() == nil {
			slog.Warn("Sync worker will retry", "error", err)
			delay = 5 * time.Second
		}
		if progress && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}
func (s Service) drive(ctx context.Context, worker RunWorker) (bool, error) {
	conn, err := s.DB.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	var held bool
	if err = conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock(55303,2)").Scan(&held); err != nil || !held {
		return false, err
	}
	defer func() {
		unlock, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if _, err := conn.ExecContext(unlock, "SELECT pg_advisory_unlock(55303,2)"); err != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	var id uuid.UUID
	var recorded int
	err = conn.QueryRowContext(ctx, `SELECT run_id,worker_count FROM sync.collection_runs WHERE status='running'
 AND NOT EXISTS(SELECT 1 FROM jsonb_array_elements(control_events) e
 WHERE e->>'action'='pause' AND (e->>'resume_at')::timestamptz > now()) LIMIT 1`).Scan(&id, &recorded)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// 启动参数是持续生效的并发入口：恢复已存在的轮次同样以本次启动的 -workers 为准，
	// 被替换的旧值留在 worker_count_previous 里便于核对。
	if recorded != s.Workers {
		if _, err = conn.ExecContext(ctx, `UPDATE sync.collection_runs
 SET worker_count_previous=worker_count, worker_count=$2 WHERE run_id=$1`, id, s.Workers); err != nil {
			return false, err
		}
		slog.Info("Sync run workers replaced by startup setting", "run", id, "previous", recorded, "workers", s.Workers)
	}
	return true, worker.Run(ctx, id, s.Workers, s.Workers)
}
