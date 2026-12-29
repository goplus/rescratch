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
 SELECT origin_key,inaccessible_since,last_inaccessible_at,rescan_round,observations,
 (SELECT jsonb_agg(id) FROM unnest(members) r, LATERAL generate_series(lower(r),upper(r)-1) id) FROM taken`, key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	history := map[d.ProjectID]*pendingHistory{}
	for rows.Next() {
		var h pendingHistory
		var raw, observations []byte
		if err = rows.Scan(&h.origin, &h.since, &h.last, &h.round, &observations, &raw); err != nil {
			return nil, err
		}
		var members []d.ProjectID
		if err = json.Unmarshal(raw, &members); err != nil {
			return nil, err
		}
		var times map[d.ProjectID][2]int64
		if observations != nil {
			if err = json.Unmarshal(observations, &times); err != nil {
				return nil, err
			}
		}
		for _, id := range members {
			entry := h
			if times != nil {
				pair, ok := times[id]
				if !ok {
					return nil, d.ErrConflict
				}
				first, last := time.UnixMicro(pair[0]).UTC(), time.UnixMicro(pair[1]).UTC()
				entry.since, entry.last = &first, &last
			}
			history[id] = &entry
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

type pendingKey struct {
	origin   d.WorkKey
	reason   d.PendingReason
	retry    d.RetryRound
	round    int32
	observed bool
	bucket   time.Time
}
type pendingSet struct {
	ids              []d.ProjectID
	first, last, due *time.Time
	times            map[d.ProjectID][2]int64
}
type pendingSets map[pendingKey]*pendingSet

// 合并同一来源、轮次、到期分钟的记录。最晚一项到期才领取，最多晚一分钟。
func (sets pendingSets) add(h pendingHistory, reason d.PendingReason, retry d.RetryRound, next *time.Time, item d.MetadataResult) {
	var due time.Time
	if reason == d.PendingInaccessible {
		retry = 0
		if h.last != nil {
			h.round++
		}
		if h.since == nil {
			h.since = item.ObservedAt
		}
		h.last = item.ObservedAt
		due = item.ObservedAt.Add(d.RescanDelay(h.round))
	} else if next != nil && !isPermanentError(item.ErrorCode) {
		due = *next
		if item.RetryAt != nil && item.RetryAt.After(due) {
			due = *item.RetryAt
		}
	}
	key := pendingKey{h.origin, reason, retry, h.round, h.last != nil, due.UTC().Truncate(time.Minute)}
	set := sets[key]
	if set == nil {
		set = &pendingSet{}
		sets[key] = set
	}
	set.ids = append(set.ids, item.ProjectID)
	if !due.IsZero() && (set.due == nil || due.After(*set.due)) {
		set.due = &due
	}
	if h.last != nil {
		if set.first == nil || h.since.Before(*set.first) {
			set.first = h.since
		}
		if set.last == nil || h.last.After(*set.last) {
			set.last = h.last
		}
		if set.times == nil {
			set.times = make(map[d.ProjectID][2]int64)
		}
		set.times[item.ProjectID] = [2]int64{h.since.UnixMicro(), h.last.UnixMicro()}
	}
}
func (sets pendingSets) write(ctx context.Context, tx *sql.Tx, failure d.WorkKey) error {
	for key, set := range sets {
		var observations any
		if len(set.times) > 1 {
			raw, err := json.Marshal(set.times)
			if err != nil {
				return err
			}
			observations = string(raw)
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO discovery.pending_ids(origin_key,reason,members,inaccessible_since,last_inaccessible_at,rescan_round,retry_round,next_check_at,last_failure_key,observations)
  VALUES($1,$2,$3::int8multirange,$4,$5,$6,$7,$8,$9,$10)`, key.origin, key.reason, members(set.ids), set.first, set.last, key.round, key.retry, set.due, failure, observations)
		if err != nil {
			return err
		}
	}
	return nil
}
