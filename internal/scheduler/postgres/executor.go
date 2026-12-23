package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

// InsertExecutor 只写入新节点，已有节点的心跳和会话不能被初始化覆盖。
func (s Store) InsertExecutor(ctx context.Context, e scheduler.Executor) error {
	var snapshot any
	if e.LatestSnapshot != nil {
		h := e.LatestSnapshot
		if !h.State.Valid() || !h.Capacity.Valid(true) || !h.Used.Valid(false) {
			return errors.New("invalid executor snapshot")
		}
		raw, err := json.Marshal(h)
		if err != nil {
			return err
		}
		snapshot = string(raw)
	}
	_, err := s.DB.ExecContext(ctx, `
        INSERT INTO scheduler.executors
            (id,name,endpoint,task_types,resource_pool_ids,max_concurrency,enabled,
             session_id,last_heartbeat_at,latest_snapshot)
        VALUES ($1,$2,$3,$4,COALESCE($5::text[],'{}'),$6,$7,$8,$9,$10)`,
		e.ID, e.Name, e.Endpoint, pq.Array(e.TaskTypes), pq.Array(e.ResourcePoolIDs),
		e.MaxConcurrency, e.Enabled, e.SessionID, e.LastHeartbeatAt, snapshot)
	return err
}

const selectExecutor = `
        SELECT id,name,endpoint,task_types,resource_pool_ids,max_concurrency,enabled,session_id,
               last_heartbeat_at,latest_snapshot,created_at,updated_at FROM scheduler.executors`

func (s Store) Executor(ctx context.Context, id string) (scheduler.Executor, error) {
	return scanExecutor(s.DB.QueryRowContext(ctx, selectExecutor+` WHERE id=$1`, id))
}

func scanExecutor(row scanner) (scheduler.Executor, error) {
	var e scheduler.Executor
	var raw []byte
	err := row.Scan(
		&e.ID, &e.Name, &e.Endpoint, pq.Array(&e.TaskTypes), pq.Array(&e.ResourcePoolIDs), &e.MaxConcurrency, &e.Enabled,
		&e.SessionID, &e.LastHeartbeatAt, &raw, &e.CreatedAt, &e.UpdatedAt)
	if err != nil {
		return scheduler.Executor{}, err
	}
	if raw != nil {
		err = json.Unmarshal(raw, &e.LatestSnapshot)
	}
	return e, err
}
