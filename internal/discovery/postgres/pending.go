package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

type pendingHistory struct {
	origin d.WorkKey  // 最初产生集合的任务
	since  *time.Time // 本次不可访问周期起点
	last   *time.Time // 最近一次确认不可访问的时间
	round  int32      // 正常复扫已完成轮次
}

func takePending(ctx context.Context, tx *sql.Tx, key d.WorkKey, ids []d.ProjectID) (map[d.ProjectID]*pendingHistory, error) {
	rows, err := tx.QueryContext(ctx, `WITH taken AS (DELETE FROM discovery.pending_ids WHERE claimed_by=$1 RETURNING *)
 SELECT origin_key,inaccessible_since,last_inaccessible_at,rescan_round,
 (SELECT jsonb_agg(id) FROM unnest(members) r, LATERAL generate_series(lower(r),upper(r)-1) id) FROM taken`, key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	history := map[d.ProjectID]*pendingHistory{}
	for rows.Next() {
		var h pendingHistory
		var raw []byte
		if err = rows.Scan(&h.origin, &h.since, &h.last, &h.round, &raw); err != nil {
			return nil, err
		}
		var members []d.ProjectID
		if err = json.Unmarshal(raw, &members); err != nil {
			return nil, err
		}
		for _, id := range members {
			history[id] = &h
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if len(history) != len(ids) {
		return nil, d.ErrConflict
	}
	for _, id := range ids {
		if history[id] == nil {
			return nil, d.ErrConflict
		}
	}
	return history, nil
}

type followCounts struct {
	Positive d.Count // 变化作品数或重新公开数
	Total    d.Count // 可比复访数或已确认复扫数
}

func recordRefreshFailure(ctx context.Context, tx *sql.Tx, sub d.Submission, item d.MetadataResult, retry d.RetryRound, next *time.Time) error {
	if isPermanentError(item.ErrorCode) {
		next = nil
	}
	if next != nil && item.RetryAt != nil && item.RetryAt.After(*next) {
		next = item.RetryAt
	}
	_, err := tx.ExecContext(ctx, `UPDATE discovery.targets SET status='blocked',retry_round=$2,next_check_at=$3,recovery_ref=$4
 WHERE target_id=$1 AND generation=$5`, sub.Target.TargetID, retry, next, item.RecoveryRef, sub.Target.Generation)
	return err
}
