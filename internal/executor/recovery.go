package executor

import (
	"context"
	"database/sql/driver"
	"errors"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// LockNode 以专用数据库连接持有节点排他锁，确保重启时没有第二个进程在执行同一批派发。
// 连接中断时取消服务上下文，避免失去所有权后继续受理工作。
func (s *PostgresStore) LockNode(parent context.Context) (context.Context, func(), error) {
	if !s.available() {
		return nil, nil, ErrStoreUnavailable
	}
	conn, err := s.DB.Conn(parent)
	if err != nil {
		return nil, nil, err
	}
	// 会话锁不占用长事务。解锁失败时丢弃物理连接，避免把持锁连接放回连接池。
	release := func() {
		unlock, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if _, err := conn.ExecContext(unlock, `SELECT pg_advisory_unlock(hashtextextended('executor:'||$1,0))`, s.ExecutorID); err != nil {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		conn.Close()
	}
	var acquired bool
	err = conn.QueryRowContext(parent, `SELECT pg_try_advisory_lock(hashtextextended('executor:'||$1,0))`, s.ExecutorID).Scan(&acquired)
	if err != nil || !acquired {
		release()
		if err == nil {
			err = errors.New("executor node is already active")
		}
		return nil, nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		timer := time.NewTicker(3 * time.Second)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				check, stop := context.WithTimeout(ctx, 3*time.Second)
				err := conn.PingContext(check)
				stop()
				if err != nil {
					cancel()
					return
				}
			}
		}
	}()
	return ctx, func() {
		cancel()
		<-done
		release()
	}, nil
}

// Recover 只在进程持有节点锁后调用。每轮跳过本机在途记录，恢复受理后退出、阶段落盘后退出等情况。
func (w *Workers) Recover(ctx context.Context, r *Runtime, s *PostgresStore) error {
	rows, err := s.DB.QueryContext(ctx, `SELECT dispatch_json,run_snapshot FROM sync.collection_runs
		WHERE executor_id=$1 AND dispatch_id IS NOT NULL AND status IN ('accepted','executing')
		ORDER BY started_at,run_id LIMIT $2`, s.ExecutorID, w.limit)
	if err != nil {
		return err
	}
	type pending struct {
		run     Run
		request api.Dispatch
	}
	var batch []pending
	for rows.Next() {
		run, d, _, err := loadRun(rows)
		if err != nil {
			rows.Close()
			return err
		}
		batch = append(batch, pending{run, d})
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	for _, item := range batch {
		run, d := item.run, item.request
		if !w.claim(run.DispatchID) {
			continue
		}
		if now := r.now(); expired(now, d.Deadline, d.LeaseExpiresAt) {
			err := s.expire(ctx, run, now)
			w.release(run.DispatchID)
			if err != nil && !errors.Is(err, ErrStaleRun) {
				return err
			}
			continue
		}
		w.launch(run.DispatchID, func(workerCtx context.Context) (Run, error) {
			return r.Resume(workerCtx, d, run.Sequence)
		})
	}
	return nil
}

// 只有持有节点所有权并确认本地没有在执行，才允许将过期的旧租约转为失败或取消。
func (s *PostgresStore) expire(ctx context.Context, run Run, now time.Time) error {
	if run.State == RunAccepted {
		run.State = RunRunning
		run.Sequence++
		run.UpdatedAt = now
		if err := s.Update(ctx, run, run.Sequence-1); err != nil {
			return err
		}
	}
	run.State, run.ErrorCode, run.Error = RunFailed, "LEASE_EXPIRED", "execution lease expired before recovery"
	run.RetryAt = &now
	if expired(now, run.Deadline) {
		run.State, run.ErrorCode, run.Error = RunCancelled, "CANCELLED", "task deadline expired"
		run.RetryAt = nil
	}
	run.Result.ResultRef = ""
	run.Result.Facts = nil
	run.Sequence++
	run.UpdatedAt = now
	return s.Update(ctx, run, run.Sequence-1)
}
