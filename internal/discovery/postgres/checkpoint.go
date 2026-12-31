package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/lib/pq"
)

// FreezeScan 每次只锁一个区间。空窗口也推进游标，调用方可立即继续。
// retryDelay 是等待提交响应的期限，响应丢失后使用原始窗口重发。
func (s *Store) FreezeScan(ctx context.Context, now time.Time, limit int, retryDelay time.Duration, pauses map[d.Group]time.Time) (*d.ScanWindow, bool, error) {
	if limit < 1 || limit > d.MaxScanWindow || retryDelay <= 0 || now.IsZero() {
		return nil, false, d.ErrConflict
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback()
	var w d.ScanWindow
	var low, high, next d.ProjectID
	var raw []byte
	err = tx.QueryRowContext(ctx, `SELECT range_id,low_id,high_id,next_id,scan_round,revision,pending_window
 FROM discovery.scan_ranges
 WHERE (retry_at IS NULL OR retry_at<=$1) AND (next_id>=low_id OR next_scan_at<=$1)
 AND CASE WHEN scan_round=1 AND next_id>=low_id THEN $2::boolean ELSE $3::boolean END
 ORDER BY retry_at NULLS LAST,next_scan_at NULLS LAST,high_id DESC
 LIMIT 1 FOR UPDATE SKIP LOCKED`, now, !now.Before(pauses[d.GroupDiscovery]), !now.Before(pauses[d.GroupRescan])).Scan(&w.Range, &low, &high, &next, &w.Round, &w.Revision, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if next < low {
		w.Round++
		next = high
	}
	if raw != nil {
		var saved d.ScanWindow
		if err = json.Unmarshal(raw, &saved); err != nil {
			return nil, false, err
		}
		if saved.Range != w.Range || saved.Round != w.Round || saved.Revision != w.Revision || saved.Low < low || len(saved.IDs) == 0 || len(saved.IDs) > d.MaxScanWindow || saved.IDs[0] != next || saved.EligibleAt.IsZero() {
			return nil, false, d.ErrConflict
		}
		for i, id := range saved.IDs {
			if id < saved.Low || i > 0 && id >= saved.IDs[i-1] {
				return nil, false, d.ErrConflict
			}
		}
		w = saved
	} else {
		w.Low = max(low, next-d.ProjectID(limit)+1)
		w.EligibleAt = now.UTC()
		var ids pq.Int64Array
		err = tx.QueryRowContext(ctx, `SELECT ARRAY(SELECT id FROM generate_series($1::bigint,$2::bigint,-1) AS id
 WHERE NOT EXISTS (SELECT FROM discovery.project_state WHERE project_id=id)
 ORDER BY id DESC)`, next, w.Low).Scan(&ids)
		if err != nil {
			return nil, false, err
		}
		for _, id := range ids {
			w.IDs = append(w.IDs, d.ProjectID(id))
		}
	}
	w.Revision++
	var pending any
	var retry any
	if len(w.IDs) == 0 {
		next = w.Low - 1
	} else {
		next = w.IDs[0]
		pending, err = json.Marshal(w)
		if err != nil {
			return nil, false, err
		}
		retry = now.Add(retryDelay)
	}
	_, err = tx.ExecContext(ctx, `UPDATE discovery.scan_ranges SET scan_round=$2,next_id=$3,
 revision=$4,pending_window=$5,retry_at=$6,next_scan_at=NULL WHERE range_id=$1`, w.Range, w.Round, next, w.Revision, pending, retry)
	if err != nil {
		return nil, false, err
	}
	if err = tx.Commit(); err != nil {
		return nil, false, err
	}
	if pending == nil {
		return nil, true, nil
	}
	return &w, true, nil
}

// CommitScan 校验冻结窗口后原子替换后缀。已过期响应不能推进下一轮游标。
func (s *Store) CommitScan(ctx context.Context, w d.ScanWindow, a d.ScanAdmission, now time.Time) error {
	if err := w.CheckPrefix(a); err != nil {
		return err
	}
	original, err := json.Marshal(w)
	if err != nil {
		return err
	}
	revision := w.Revision
	var pending, retry any
	next := w.Low - 1
	remaining := w.IDs[a.AcceptedCount:]
	var review any
	if len(remaining) > 0 {
		switch a.Items[a.AcceptedCount].Code {
		case "QUEUE_FULL":
			retry = now.Add(a.RetryAfter)
		case "INVALID_TASK", "INPUT_CONFLICT":
			// 明确拒绝的单项单独保留，后续候选仍可提交。
			review = remaining[0]
			remaining = remaining[1:]
		case "IN_FLIGHT":
			// 同一作品的上一轮可能尚未 ACK，不可跳过或抢占其结果。
			retry = now.Add(max(time.Second, a.RetryAfter))
		default:
			retry = "infinity"
		}
	}
	if len(remaining) > 0 {
		w.IDs = remaining
		next = w.IDs[0]
		w.Revision++
		pending, err = json.Marshal(w)
		if err != nil {
			return err
		}
	}
	mode := "discovery"
	if w.Round > 1 {
		mode = "rescan"
	}
	var n int
	err = s.DB.QueryRowContext(ctx, `WITH advanced AS (
 UPDATE discovery.scan_ranges SET next_id=$1,pending_window=$2,retry_at=$3,revision=revision+1
 WHERE range_id=$4 AND revision=$5 AND pending_window=$6::jsonb RETURNING range_id
 ), isolated AS (
 INSERT INTO discovery.project_state(project_id,mode,phase,submit_spec)
 SELECT $7::bigint,$8,'review',$6::jsonb FROM advanced WHERE $7::bigint IS NOT NULL
 ON CONFLICT (project_id) DO NOTHING)
 SELECT count(*) FROM advanced`, next, pending, retry, w.Range, revision, original, review, mode).Scan(&n)
	if err != nil {
		return err
	}
	if n != 1 {
		return d.ErrStaleCandidate
	}
	return nil
}

// ScanCovered 判断扫描结果是否已由持久化游标覆盖。调用方仍需校验工作键和任务身份。
func (s *Store) ScanCovered(ctx context.Context, r d.RangeID, round int64, id d.ProjectID) (bool, error) {
	tx, err := s.DB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	rows, err := loadCoverage(ctx, tx, []int64{int64(r)})
	return rows[r].covers(round, id), err
}
