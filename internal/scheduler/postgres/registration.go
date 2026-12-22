package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/lib/pq"
)

var ErrStaleHeartbeat = errors.New("invalid or stale executor heartbeat")

// RegisterExecutor 由可信控制面调用。新进程必须重新采样，不能继承旧进程的接单状态。
func (c *Core) RegisterExecutor(ctx context.Context, r api.ExecutorRegistration) (string, error) {
	if strings.TrimSpace(r.ExecutorID) == "" || strings.TrimSpace(r.Endpoint) == "" || r.MaxConcurrency < 0 || len(r.TaskTypes) == 0 {
		return "", errors.New("invalid executor registration")
	}
	for _, kind := range r.TaskTypes {
		profile, ok := c.policy.Types[kind]
		if !ok {
			return "", errors.New("unknown executor task type")
		}
		for _, id := range profile.ResourcePoolIDs {
			if !slices.Contains(r.ResourcePoolIDs, id) {
				return "", errors.New("missing executor pool capability")
			}
		}
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if _, err = c.lockState(ctx, tx); err != nil {
		return "", err
	}
	var session string
	err = tx.QueryRowContext(ctx, `INSERT INTO scheduler.executors
  (id,name,endpoint,task_types,resource_pool_ids,max_concurrency,session_id)
  VALUES($1,$2,$3,$4,COALESCE($5::text[],'{}'),$6,gen_random_uuid()::text)
  ON CONFLICT(id) DO UPDATE SET name=excluded.name,endpoint=excluded.endpoint,
    task_types=excluded.task_types,resource_pool_ids=excluded.resource_pool_ids,max_concurrency=excluded.max_concurrency,
    session_id=excluded.session_id,last_heartbeat_at=NULL,latest_snapshot=NULL,updated_at=clock_timestamp()
  RETURNING session_id`, r.ExecutorID, r.Name, r.Endpoint, pq.Array(r.TaskTypes), pq.Array(r.ResourcePoolIDs), r.MaxConcurrency).Scan(&session)
	if err != nil {
		return "", err
	}
	if err = appendEvent(ctx, tx, event{executor: r.ExecutorID, kind: "executor_registered"}); err != nil {
		return "", err
	}
	if err = tx.Commit(); err != nil {
		return "", err
	}
	return session, nil
}

func (c *Core) Heartbeat(ctx context.Context, h api.ExecutorSnapshot) error {
	cap, used := h.Capacity, h.Used
	if h.SessionID == "" || h.Sequence <= 0 || h.SampleWindowMS <= 0 || h.SampledAt.IsZero() ||
		h.Running < 0 || h.QueueSize < 0 || cap.Slots < 0 || cap.CPUMillis <= 0 || cap.MemoryBytes <= 0 ||
		cap.RxBytesPerSec <= 0 || cap.TxBytesPerSec <= 0 || used.CPUMillis < 0 || used.MemoryBytes < 0 ||
		used.RxBytesPerSec < 0 || used.TxBytesPerSec < 0 || used.Slots < 0 {
		return ErrStaleHeartbeat
	}
	switch h.State {
	case "ready", "busy", "draining", "unhealthy":
	default:
		return ErrStaleHeartbeat
	}
	raw, err := json.Marshal(h)
	if err != nil {
		return err
	}
	// 由数据库记录到达时间。乱序、旧会话和过期样本不能续命。
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	state, err := c.lockState(ctx, tx)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE scheduler.executors
  SET latest_snapshot=$1,last_heartbeat_at=clock_timestamp(),updated_at=clock_timestamp()
  WHERE id=$2 AND session_id=$3
   AND (latest_snapshot IS NULL OR ((latest_snapshot->>'sequence')::bigint<$4
        AND (latest_snapshot->>'sampled_at')::timestamptz<=$5))
   AND $5::timestamptz BETWEEN clock_timestamp()-$6*interval '1 microsecond' AND clock_timestamp()`,
		string(raw), h.ExecutorID, h.SessionID, h.Sequence, h.SampledAt, c.policy.HeartbeatTTL/time.Microsecond)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return ErrStaleHeartbeat
	}
	if err = sampleLoad(ctx, tx, h, state.EstimatorAlpha); err != nil {
		return err
	}
	return tx.Commit()
}
