package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/lib/pq"
)

// AssetReference 标识需要独立核对的作品版本。
type AssetReference struct {
	Project d.ProjectID
	Version d.VersionID
}

type Store struct {
	batch            *d.DispatchBatch // 仅组批期间的局部 Store 使用
	batches          map[d.Group]*targetBatch
	Estimates        *Estimates // 可选的增量统计，空值沿用历史查询
	CurrentArchives  func(context.Context, map[d.ProjectID]time.Time) (map[d.ProjectID]*d.ArchiveResult, error)
	CurrentArchive   func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error)                               // 返回同一修改时间下有凭证的当前版本
	VerifyReferences func(context.Context, []AssetReference, d.AssetMD5Ext, d.ReceiptRef) (map[AssetReference]bool, error) // 事务外按批核对，只有明确通过的引用才可完成
	History          MetricsReader                                                                                         // 有授权的 Archive 历史只读客户端，模拟模式可为空
	DB               *sql.DB                                                                                               // 发现侧数据库连接池
	RetryDelay       func(d.RetryRound) time.Duration                                                                      // 按补查轮次返回等待时长，未指定时使用随机退避
	Timing           LockTimingRecorder                                                                                    // 可选的数据库等待和持锁时间记录器
}

type LockTiming struct{ ConnectionWait, LockWait, HoldTime time.Duration }
type LockTimingRecorder interface{ RecordLockTiming(LockTiming) }

// PruneTimings 每次只提交一批，返回是否需要继续清理。
func (s *Store) PruneTimings(ctx context.Context, before time.Time) (bool, error) {
	const batchSize = 1000
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	// 保留最近 30 天内的日快照，历史重放按原始截止时间重建。
	// 清理与同日读者互斥。第一批先删完成标记，重放不会读到残缺排名。
	pruned, err := s.DB.ExecContext(ctx, `WITH oldest AS MATERIALIZED (
 SELECT cutoff FROM discovery.heat_ranks WHERE cutoff<$1 ORDER BY cutoff LIMIT 1),
 locked AS MATERIALIZED (SELECT cutoff FROM oldest WHERE
 pg_try_advisory_xact_lock(139004,(extract(epoch FROM cutoff)/86400)::int))
 DELETE FROM discovery.heat_ranks WHERE ctid IN (
 SELECT r.ctid FROM discovery.heat_ranks r JOIN locked USING(cutoff)
 WHERE metric=0 AND rate='Infinity'
 UNION ALL (SELECT r.ctid FROM discovery.heat_ranks r JOIN locked USING(cutoff)
 WHERE NOT (metric=0 AND rate='Infinity') LIMIT $2))`, before, batchSize-1)
	if err != nil {
		return false, err
	}
	if n, err := pruned.RowsAffected(); err != nil || n >= batchSize-1 {
		return n >= batchSize-1, err
	}
	result, err := s.DB.ExecContext(ctx, `DELETE FROM discovery.task_timings WHERE timing_id IN (
 SELECT timing_id FROM discovery.task_timings WHERE recorded_at < $1
 ORDER BY recorded_at LIMIT $2
 )`, before, batchSize)
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == batchSize, err
}

var _ d.Repository = (*Store)(nil)

// 同一事务锁串行化范围登记、任务领取及回执应用，防止进度与待办集合分叉。
const discoveryLockID int64 = 139001

func locked(ctx context.Context, db *sql.DB) (*sql.Tx, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, discoveryLockID); err != nil {
		tx.Rollback()
		return nil, err
	}
	return tx, nil
}

func (s *Store) beginLocked(ctx context.Context) (*sql.Tx, func(), error) {
	return s.beginWrite(ctx, true)
}

func (s *Store) beginWrite(ctx context.Context, global bool) (*sql.Tx, func(), error) {
	started := time.Now()
	tx, err := s.DB.BeginTx(ctx, nil)
	connectionWait := time.Since(started)
	if err != nil {
		return nil, nil, err
	}
	var lockWait time.Duration
	if global {
		lockStarted := time.Now()
		if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, discoveryLockID); err != nil {
			_ = tx.Rollback()
			return nil, nil, err
		}
		lockWait = time.Since(lockStarted)
	}
	holdStarted := time.Now()
	record := func() {
		if global && s.Timing != nil {
			s.Timing.RecordLockTiming(LockTiming{ConnectionWait: connectionWait, LockWait: lockWait, HoldTime: time.Since(holdStarted)})
		}
	}
	return tx, sync.OnceFunc(record), nil
}
func (s *Store) RegisterRange(ctx context.Context, b d.IDRange) error {
	return s.registerRange(ctx, b, false)
}

func (s *Store) registerRange(ctx context.Context, b d.IDRange, checkpoints bool) error {
	if err := b.Validate(); err != nil {
		return err
	}
	tx, recordLock, err := s.beginLocked(ctx)
	if err != nil {
		return err
	}
	defer recordLock()
	defer tx.Rollback()
	var low, high sql.NullInt64
	if err = tx.QueryRowContext(ctx, `SELECT min(low_id),max(high_id) FROM discovery.scan_ranges`).Scan(&low, &high); err != nil {
		return err
	}
	if checkpoints {
		var legacy bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM discovery.scan_ranges WHERE NOT checkpoint_ready)`).Scan(&legacy); err != nil {
			return err
		}
		if legacy {
			return errors.New("backfill legacy discovery ranges before starting checkpoint mode")
		}
	} else {
		var ready bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM discovery.scan_ranges s WHERE (to_jsonb(s)->>'checkpoint_ready')::boolean)`).Scan(&ready); err != nil {
			return err
		}
		if ready {
			return errors.New("discovery database already uses checkpoints")
		}
	}
	// Each extension owns a separate cursor. Never reopen an existing range.
	insert := func(start, end d.ProjectID) error {
		if !checkpoints {
			_, err := tx.ExecContext(ctx, `INSERT INTO discovery.scan_ranges(low_id,high_id,next_id) VALUES($1,$2,$2)`, start, end)
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO discovery.scan_ranges(low_id,high_id,next_id,checkpoint_ready)
 SELECT lo,least(lo::numeric+999999,$2)::bigint,least(lo::numeric+999999,$2)::bigint,true
 FROM generate_series($1::bigint,$2::bigint,1000000) lo`, start, end)
		return err
	}
	if !low.Valid {
		if err := insert(b.Low, b.High); err != nil {
			return err
		}
		return tx.Commit()
	}
	oldLow, oldHigh := d.ProjectID(low.Int64), d.ProjectID(high.Int64)
	if b.Low > oldLow || b.High < oldHigh {
		return fmt.Errorf("discovery range must include the registered interval [%d, %d]", oldLow, oldHigh)
	}
	if b.Low < oldLow {
		if err := insert(b.Low, oldLow-1); err != nil {
			return err
		}
	}
	if b.High > oldHigh {
		if err := insert(oldHigh+1, b.High); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) SelectCandidate(ctx context.Context, limit int, now time.Time) (*d.Candidate, error) {
	if limit < 1 || limit > d.MaxBatchSize {
		return nil, fmt.Errorf("invalid discovery batch limit")
	}
	c := d.Candidate{EligibleAt: now}
	var idsRaw []byte
	err := s.DB.QueryRowContext(ctx, `SELECT p.set_id,p.origin_key,p.last_failure_key,p.reason,p.retry_round,p.next_check_at,
 (SELECT jsonb_agg(id ORDER BY id) FROM (
    -- multirange 按升序展开区间，先截取前缀，避免对全部作品排序。
    SELECT generate_series(lower(r),upper(r)-1) id FROM unnest(p.members) r
    LIMIT CASE WHEN p.reason='save_failed' THEN 1 ELSE $2::bigint END
 ) x)
 FROM discovery.pending_ids p JOIN discovery.submissions origin ON origin.work_key=p.origin_key
 WHERE p.claimed_by IS NULL AND p.next_check_at <= $1 AND p.reason IN ('unknown','save_failed','rejected')
 AND p.last_inaccessible_at IS NULL AND origin.spec->>'group'='scratch-discovery'
 ORDER BY p.next_check_at,p.set_id LIMIT 1`, now, limit).Scan(&c.SetID, &c.OriginKey, &c.FailureKey, &c.Reason, &c.RetryRound, &c.EligibleAt, &idsRaw)
	if err == nil {
		if err = json.Unmarshal(idsRaw, &c.IDs); err != nil {
			return nil, err
		}
		if c.Reason == d.PendingSaveFailed {
			if err = s.recovery(ctx, &c); err != nil {
				return nil, err
			}
		}
		return &c, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	var low, high d.ProjectID
	err = s.DB.QueryRowContext(ctx, `SELECT range_id,low_id,next_id FROM discovery.scan_ranges WHERE next_id>=low_id ORDER BY high_id DESC LIMIT 1`).Scan(&c.RangeID, &low, &high)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	c.Bounds = &d.IDRange{
		Low:  max(low, high-d.ProjectID(limit)+1),
		High: high,
	}
	return &c, nil
}

const submissionColumns = `work_key,task_id,range_id,target_id,generation,outcome,spec,estimate,actual_usage,actual_duration_ms,created_at,applied_at,rejection_reason,retry_at`

type rowScanner interface{ Scan(...any) error }

func readSubmission(row rowScanner) (d.Submission, error) {
	var s d.Submission
	var spec, estimate, usage []byte
	var id *d.TargetID
	var generation *d.Generation
	err := row.Scan(&s.WorkKey, &s.TaskID, &s.RangeID, &id, &generation, &s.Outcome, &spec, &estimate, &usage, &s.ActualDurationMS, &s.CreatedAt, &s.AppliedAt, &s.RejectionReason, &s.RetryAt)
	if err != nil {
		return s, err
	}
	if id != nil && generation != nil {
		s.Target = &d.TargetGeneration{
			TargetID:   *id,
			Generation: *generation,
		}
	}
	s.Spec, err = decodeSpec(spec)
	if err != nil {
		return s, err
	}
	s.Estimate, err = decodeEstimate(estimate)
	if err != nil {
		return s, err
	}
	if len(usage) > 0 {
		var u usageJSON
		if err = json.Unmarshal(usage, &u); err != nil {
			return s, err
		}
		v := u.domain()
		s.ActualUsage = &v
	}
	return s, nil
}
func (s *Store) Waiting(ctx context.Context) (*d.Submission, error) {
	return s.WaitingGroup(ctx, d.GroupDiscovery)
}
func (s *Store) WaitingGroup(ctx context.Context, group d.Group) (*d.Submission, error) {
	sub, err := readSubmission(s.DB.QueryRowContext(ctx, `SELECT `+submissionColumns+` FROM discovery.submissions WHERE spec->>'submitter'='scratch' AND spec->>'group'=$1 AND task_id IS NULL AND applied_at IS NULL AND dispatch_key IS NULL AND batch_key IS NULL ORDER BY created_at LIMIT 1`, group))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &sub, err
}
func (s *Store) SubmissionForTask(ctx context.Context, id d.TaskID) (*d.Submission, error) {
	sub, err := readSubmission(s.DB.QueryRowContext(ctx, `SELECT `+submissionColumns+` FROM discovery.submissions WHERE task_id=$1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if _, ok := sub.Spec.Payload.(d.BatchPayload); ok && err == nil {
		members, err := s.DispatchMembers(ctx, sub.WorkKey)
		if err != nil {
			return nil, err
		}
		b := d.DispatchBatch{Key: sub.WorkKey, Members: members}
		sub.Spec, err = b.Spec()
		if err != nil {
			return nil, err
		}
	}
	return &sub, err
}

// MissingReceipts 只查 before（含）以前创建且没有任何终态的原单。
// 已隔离的冲突和死信要保留现场，重复补收无法修复它们。
func (s *Store) MissingReceipts(ctx context.Context, before time.Time, after *d.ReceiptKey, limit int) ([]d.ReceiptKey, error) {
	var at *time.Time
	var key d.WorkKey
	if after != nil {
		at = &after.CreatedAt
		key = after.WorkKey
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT created_at,work_key,task_id FROM discovery.submissions s
 WHERE batch_key IS NULL AND applied_at IS NULL AND task_id IS NOT NULL AND created_at <= $1
 AND ($2::timestamptz IS NULL OR (created_at,work_key)>($2,$3))
 AND NOT EXISTS (SELECT 1 FROM discovery.inbox i WHERE i.task_id=s.task_id)
 ORDER BY created_at,work_key LIMIT $4`, before, at, key, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []d.ReceiptKey
	for rows.Next() {
		var k d.ReceiptKey
		if err := rows.Scan(&k.CreatedAt, &k.WorkKey, &k.TaskID); err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

func members(ids []d.ProjectID) string {
	var out strings.Builder
	out.WriteByte('{')
	for i := 0; i < len(ids); i++ {
		low, high := ids[i], ids[i]
		for i+1 < len(ids) && ids[i+1] == high+1 {
			i++
			high = ids[i]
		}
		if out.Len() > 1 {
			out.WriteByte(',')
		}
		fmt.Fprintf(&out, "[%d,%d)", low, high+1)
	}
	out.WriteByte('}')
	return out.String()
}
func (s *Store) Claim(ctx context.Context, c d.Candidate, spec d.TaskSpec, estimate d.Estimate) (d.Submission, error) {
	var out d.Submission
	if err := spec.Validate(); err != nil {
		return out, err
	}
	payload, ok := spec.Payload.(d.MetadataPayload)
	inputs, inputOK := estimate.Inputs.(d.ScanEstimateInputs)
	if !inputOK {
		return out, fmt.Errorf("invalid scan estimate inputs")
	}
	if c.Group() != d.GroupDiscovery && (inputs.Follow == nil || inputs.Follow.Group != c.Group() || inputs.Follow.Band != c.Band || c.EligibleAt.After(estimate.AsOf)) {
		return out, d.ErrStaleCandidate
	}
	if !ok || c.Objects() <= 0 || c.Objects() > d.MaxBatchSize || spec.WorkKey != c.Key() || spec.Group != c.Group() || spec.Submitter != "scratch" ||
		!reflect.DeepEqual(payload.Range, c.Bounds) || !reflect.DeepEqual(payload.ProjectIDs, c.IDs) ||
		!reflect.DeepEqual(payload.RecoveryRef, c.RecoveryRef) ||
		inputs.Objects != c.Objects() || inputs.OriginKey != c.OriginKey || inputs.RetryRound != c.RetryRound || !spec.EligibleAt.Equal(c.EligibleAt) {
		return out, fmt.Errorf("submission does not match candidate")
	}
	specRaw, err := encodeSpec(spec)
	if err != nil {
		return out, err
	}
	estRaw, err := encodeEstimate(estimate)
	if err != nil {
		return out, err
	}
	tx, recordLock, err := s.beginLocked(ctx)
	if err != nil {
		return out, err
	}
	defer recordLock()
	defer tx.Rollback()
	var waiting bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM discovery.submissions WHERE spec->>'submitter'=$1 AND spec->>'group'=$2 AND task_id IS NULL AND applied_at IS NULL AND dispatch_key IS NULL AND batch_key IS NULL)`, spec.Submitter, spec.Group).Scan(&waiting); err != nil {
		return out, err
	}
	if c.Target != nil {
		if err := s.checkBatch(ctx, tx, spec.Group); err != nil {
			return out, err
		}
	}
	if waiting {
		return out, d.ErrStaleCandidate
	}
	var targetID *d.TargetID
	var generation *d.Generation
	var rangeID *d.RangeID
	if c.Bounds != nil {
		var next d.ProjectID
		if err = tx.QueryRowContext(ctx, `SELECT next_id FROM discovery.scan_ranges WHERE range_id=$1 FOR UPDATE`, c.RangeID).Scan(&next); err != nil {
			return out, err
		}
		if next != c.Bounds.High {
			return out, d.ErrStaleCandidate
		}
		rangeID = &c.RangeID
	} else if c.Target != nil {
		if err = claimRefresh(ctx, tx, c); err != nil {
			return out, err
		}
		targetID, generation = &c.Target.TargetID, &c.Target.Generation
	} else if len(c.Parts) > 0 {
		var ids []d.ProjectID
		for _, part := range c.Parts {
			if len(part.IDs) == 0 || part.Due.After(estimate.AsOf) {
				return out, d.ErrStaleCandidate
			}
			ids = append(ids, part.IDs...)
		}
		slices.Sort(ids)
		if !slices.Equal(ids, c.IDs) {
			return out, d.ErrConflict
		}
	} else {
		var valid bool
		err = tx.QueryRowContext(ctx, `SELECT claimed_by IS NULL AND members @> $2::int8multirange AND retry_round=$3 AND next_check_at=$4 AND reason=$5 AND origin_key=$6 AND last_failure_key=$7 FROM discovery.pending_ids WHERE set_id=$1 FOR UPDATE`, c.SetID, members(c.IDs), c.RetryRound, c.EligibleAt, c.Reason, c.OriginKey, c.FailureKey).Scan(&valid)
		if errors.Is(err, sql.ErrNoRows) || err == nil && !valid {
			return out, d.ErrStaleCandidate
		}
		if err != nil {
			return out, err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO discovery.submissions(work_key,range_id,spec,estimate,created_at,target_id,generation) VALUES($1,$2,$3,$4,$5,$6,$7)`, spec.WorkKey, rangeID, string(specRaw), string(estRaw), estimate.AsOf, targetID, generation)
	if err != nil {
		return out, err
	}
	if c.Bounds != nil {
		_, err = tx.ExecContext(ctx, `UPDATE discovery.scan_ranges SET next_id=$2 WHERE range_id=$1`, c.RangeID, c.Bounds.Low-1)
	} else if c.Target == nil {
		parts := c.Parts
		if len(parts) == 0 {
			parts = []d.RescanPart{{
				SetID: c.SetID,
				IDs:   c.IDs,
			}}
		}
		err = claimSets(ctx, tx, parts, spec.WorkKey, c.Band, estimate.AsOf, len(c.Parts) > 0)
	}
	if err != nil {
		return out, err
	}
	if err = tx.Commit(); err != nil {
		return out, err
	}
	return d.Submission{
		WorkKey:   spec.WorkKey,
		RangeID:   rangeID,
		Target:    c.Target,
		Spec:      spec,
		Estimate:  estimate,
		CreatedAt: estimate.AsOf,
	}, nil
}

func (s *Store) PrepareSend(ctx context.Context, key d.WorkKey, now time.Time, enabled bool) (bool, error) {
	// 队列满明确表示尚未受理，重发前可撤销已过期的领取，释放组内等待位。
	// 受理状态未知时 retry_at 为空，仍按原工作键确认。
	var ready bool
	err := s.DB.QueryRowContext(ctx, `WITH pending AS (
 SELECT s.work_key,coalesce(s.retry_at IS NOT NULL AND (
 t.generation<>s.generation OR (t.task_type='scratch.comments.page.v1' AND t.recovery_ref IS NULL
 AND EXISTS (SELECT 1 FROM discovery.pending_ids p WHERE p.inaccessible_since IS NOT NULL AND p.members @> t.project_id))
 ),false) AS cancel
 FROM discovery.submissions s LEFT JOIN discovery.targets t USING(target_id)
 WHERE s.work_key=$1 AND s.task_id IS NULL AND s.applied_at IS NULL AND (s.retry_at IS NULL OR ($3 AND s.retry_at<=$2))
 FOR UPDATE OF s)
 UPDATE discovery.submissions s SET retry_at=NULL,
 rejection_reason=CASE WHEN p.cancel THEN 'discovery_target_unavailable' END,
 outcome=CASE WHEN p.cancel THEN 'rejected' END,applied_at=CASE WHEN p.cancel THEN $2 END
 FROM pending p WHERE s.work_key=p.work_key RETURNING NOT p.cancel`, key, now, enabled).Scan(&ready)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return ready, err
}

func (s *Store) RecordFeedback(ctx context.Context, key d.WorkKey, f d.Feedback, now time.Time) error {
	tx, recordLock, err := s.beginLocked(ctx)
	if err != nil {
		return err
	}
	defer recordLock()
	defer tx.Rollback()
	sub, err := readSubmission(tx.QueryRowContext(ctx, `SELECT `+submissionColumns+` FROM discovery.submissions WHERE work_key=$1 FOR UPDATE`, key))
	if err != nil {
		return err
	}
	if err = f.Validate(sub.Spec); err != nil {
		return err
	}
	if sub.TaskID != nil {
		if f.Kind == d.Accepted && *sub.TaskID != f.TaskID {
			return d.ErrConflict
		}
		return tx.Commit()
	}
	if sub.AppliedAt != nil {
		if f.Kind == d.Rejected && sub.RejectionReason != nil && *sub.RejectionReason == f.Reason {
			return tx.Commit()
		}
		return d.ErrConflict
	}
	switch f.Kind {
	case d.Accepted:
		_, err = tx.ExecContext(ctx, `UPDATE discovery.submissions SET task_id=$2,retry_at=NULL WHERE work_key=$1`, key, f.TaskID)
	case d.QueueFull:
		_, err = tx.ExecContext(ctx, `UPDATE discovery.submissions SET retry_at=GREATEST(retry_at,$2) WHERE work_key=$1`, key, f.RetryAt)
	case d.Rejected:
		_, err = tx.ExecContext(ctx, `UPDATE discovery.submissions SET rejection_reason=$2,applied_at=$3,retry_at=NULL,outcome=CASE WHEN target_id IS NOT NULL THEN 'rejected' END WHERE work_key=$1`, key, f.Reason, now)
		if err != nil {
			return err
		}
		p, _ := sub.Spec.Payload.(d.MetadataPayload)
		if sub.Target != nil {
			_, err = tx.ExecContext(ctx, `UPDATE discovery.targets SET next_check_at=NULL,status='blocked' WHERE target_id=$1 AND generation=$2`, sub.Target.TargetID, sub.Target.Generation)
		} else if p.Range != nil {
			_, err = tx.ExecContext(ctx, `INSERT INTO discovery.pending_ids(origin_key,reason,members,last_failure_key) VALUES($1,'rejected',int8multirange(int8range($2,$3,'[]')),$1)`, key, p.Range.Low, p.Range.High)
		} else {
			_, err = tx.ExecContext(ctx, `WITH released AS (
 DELETE FROM discovery.pending_ids WHERE claimed_by=$1
 RETURNING origin_key,reason,members,inaccessible_since,last_inaccessible_at,rescan_round,retry_round,observations,last_failure_key
 ) INSERT INTO discovery.pending_ids(origin_key,reason,members,inaccessible_since,last_inaccessible_at,rescan_round,retry_round,observations,last_failure_key)
 SELECT origin_key,reason,members,inaccessible_since,last_inaccessible_at,rescan_round,retry_round,observations,last_failure_key FROM released`, key)
		}
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) Cursor(ctx context.Context, id d.SubscriptionID) (d.EventCursor, error) {
	out := d.EventCursor{SubscriptionID: id}
	if _, err := s.DB.ExecContext(ctx, `INSERT INTO discovery.event_cursors(subscription_id) VALUES($1) ON CONFLICT DO NOTHING`, id); err != nil {
		return out, err
	}
	err := s.DB.QueryRowContext(ctx, `SELECT next_cursor,revision,repair_revision,replaying FROM discovery.event_cursors WHERE subscription_id=$1`, id).Scan(&out.NextCursor, &out.Revision, &out.RepairRevision, &out.Replaying)
	return out, err
}

// FinishRepair 仅清除本次已覆盖的缺口。并发出现的新缺口留给下一轮。
func (s *Store) FinishRepair(ctx context.Context, cursor d.EventCursor) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE discovery.event_cursors SET repair_revision=NULL WHERE subscription_id=$1 AND repair_revision=$2 AND NOT replaying
 AND NOT EXISTS(SELECT FROM discovery.submissions WHERE repair_revision IS NOT NULL)`, cursor.SubscriptionID, cursor.RepairRevision)
	return err
}

func validateEvent(e d.InboxEvent) error {
	if e.Facts.Version != 1 {
		return fmt.Errorf("unsupported facts version %d", e.Facts.Version)
	}
	if !e.TaskStatus.Valid() {
		return fmt.Errorf("invalid terminal status %q", e.TaskStatus)
	}
	if e.ID == "" || e.TaskID == "" || e.Facts.OccurredAt.IsZero() || e.ResultRef != nil && *e.ResultRef == "" || e.TaskStatus == d.TaskSucceeded && e.ResultRef == nil {
		return fmt.Errorf("invalid terminal event")
	}
	if e.Facts.ActualUsage != nil {
		if err := e.Facts.ActualUsage.Validate(); err != nil {
			return err
		}
	}
	if e.Facts.ActualDurationMS != nil && (*e.Facts.ActualDurationMS < 0 || e.TaskStatus != d.TaskSucceeded) {
		return fmt.Errorf("invalid terminal duration")
	}
	return nil
}
func sameEvent(a, b d.InboxEvent) bool {
	af, bf := a.Facts, b.Facts
	occurredEqual := af.OccurredAt.Equal(bf.OccurredAt)
	af.OccurredAt = time.Time{}
	bf.OccurredAt = time.Time{}
	return a.TaskID == b.TaskID && reflect.DeepEqual(a.ResultRef, b.ResultRef) && a.TaskStatus == b.TaskStatus && occurredEqual && reflect.DeepEqual(af, bf)
}

const eventColumns = `event_id,task_id,result_ref,task_status,facts,received_at,processed_at`

func readEvent(row rowScanner, extra ...any) (d.InboxEvent, []d.MetadataResult, error) {
	var e d.InboxEvent
	var raw []byte
	args := []any{&e.ID, &e.TaskID, &e.ResultRef, &e.TaskStatus, &raw, &e.ReceivedAt, &e.ProcessedAt}
	err := row.Scan(append(args, extra...)...)
	if err != nil {
		return e, nil, err
	}
	var f factsJSON
	err = json.Unmarshal(raw, &f)
	e.Facts = f.domain()
	return e, f.Items, err
}
func (s *Store) Receive(ctx context.Context, old d.EventCursor, page d.EventPage, now time.Time) error {
	return s.receive(ctx, &old, page, now)
}

// Recover 只幂等补入终态，不读写订阅游标。
func (s *Store) Recover(ctx context.Context, event d.InboxEvent, now time.Time) error {
	return s.receive(ctx, nil, d.EventPage{Events: []d.InboxEvent{event}}, now)
}

func (s *Store) receive(ctx context.Context, old *d.EventCursor, page d.EventPage, now time.Time) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// 先锁住旧版本。发生内容冲突时保留整页证据，但不能越过有争议的游标。
	if old != nil {
		var revision int64
		err = tx.QueryRowContext(ctx, `SELECT revision FROM discovery.event_cursors WHERE subscription_id=$1 AND revision=$2 FOR UPDATE`, old.SubscriptionID, old.Revision).Scan(&revision)
		if errors.Is(err, sql.ErrNoRows) {
			return d.ErrConflict
		}
		if err != nil {
			return err
		}
	}
	var conflict, invalid error
	var invalidIDs []string
	var unknown bool
	// 批量写入新事件。相同 ID 的后续投递仍逐条核验，包含页内重复。
	var ids, tasks, refs, statuses, facts []string
	var indexes []int64
	for index, e := range page.Events {
		switch string(e.TaskStatus) {
		case "queued", "leased", "running":
			continue
		}
		if cause := validateEvent(e); cause != nil {
			if e.TaskID == "" {
				unknown = true
			} else {
				invalidIDs = append(invalidIDs, string(e.TaskID))
			}
			invalid = errors.Join(invalid, fmt.Errorf("%w %q (task %q): %v", d.ErrInvalidEvent, e.ID, e.TaskID, cause))
			continue
		}
		raw, err := json.Marshal(factsOut(e.Facts))
		if err != nil {
			return err
		}
		ref := ""
		if e.ResultRef != nil {
			ref = string(*e.ResultRef)
		}
		ids = append(ids, string(e.ID))
		tasks = append(tasks, string(e.TaskID))
		refs = append(refs, ref)
		statuses = append(statuses, string(e.TaskStatus))
		facts = append(facts, string(raw))
		indexes = append(indexes, int64(index))
	}
	var inserted []string
	fresh := make(map[d.EventID]bool)
	if len(ids) > 0 {
		rows, err := tx.QueryContext(ctx, `INSERT INTO discovery.inbox(event_id,task_id,result_ref,task_status,facts,received_at,page_index)
 SELECT id,task,nullif(ref,''),status,raw::jsonb,$7,idx
 FROM unnest($1::text[],$2::text[],$3::text[],$4::text[],$5::text[],$6::int[]) AS batch(id,task,ref,status,raw,idx)
 ORDER BY idx ON CONFLICT(event_id) DO NOTHING RETURNING event_id`, pq.Array(ids), pq.Array(tasks), pq.Array(refs), pq.Array(statuses), pq.Array(facts), pq.Array(indexes), now)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			inserted = append(inserted, id)
			fresh[d.EventID(id)] = true
		}
		if err = rows.Err(); err != nil {
			return err
		}
	}
	for _, idx := range indexes {
		e := page.Events[idx]
		if fresh[e.ID] {
			delete(fresh, e.ID)
			continue
		}
		existing, _, err := readEvent(tx.QueryRowContext(ctx, `SELECT `+eventColumns+` FROM discovery.inbox WHERE event_id=$1`, e.ID))
		if err != nil {
			return err
		}
		if !sameEvent(existing, e) {
			if _, err = tx.ExecContext(ctx, `UPDATE discovery.inbox SET facts=jsonb_set(facts,'{conflict}','true') WHERE event_id=$1 AND NOT conflicting`, e.ID); err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, `UPDATE discovery.usage_samples SET conflicted=true WHERE task_id=$1`, existing.TaskID); err != nil {
				return err
			}
			if _, err = tx.ExecContext(ctx, `UPDATE discovery.collection_facts SET conflicted=true WHERE task_id=$1`, existing.TaskID); err != nil {
				return err
			}
			if conflict == nil {
				conflict = fmt.Errorf("event %s (stored task %s, received task %s): %w", e.ID, existing.TaskID, e.TaskID, d.ErrEventConflict)
			}
		}
	}
	// 补查和订阅可能先后送达。仅复用另一来源已应用的同一终态，
	// 保留两个事件 ID，原始事实不一致时仍走完整核验。
	if len(inserted) > 0 {
		_, err = tx.ExecContext(ctx, reuseReceiptSQL, pq.Array(inserted), now)
		if err != nil {
			return err
		}
	}
	if old != nil && conflict == nil {
		if err = trackGaps(ctx, tx, *old, page, tasks, invalidIDs, unknown); err != nil {
			return err
		}
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return errors.Join(conflict, invalid)
}

const reuseReceiptSQL = `UPDATE discovery.inbox i SET processed_at=$2
 WHERE i.event_id=ANY($1) AND i.processed_at IS NULL AND NOT i.conflicting
 AND EXISTS (SELECT 1 FROM discovery.inbox p
 WHERE p.task_id=i.task_id AND p.processed_at IS NOT NULL AND p.result_at IS NOT NULL
 AND NOT p.conflicting AND (p.event_id LIKE 'scheduler:%') <> (i.event_id LIKE 'scheduler:%')
 AND p.task_status=i.task_status AND p.result_ref IS NOT DISTINCT FROM i.result_ref
 AND (p.facts - ARRAY['collection','items','heat','follow','recovery_items'])=i.facts)`

// ReuseReceipt 覆盖两份回执都早于首次应用到达的情况。
func (s *Store) ReuseReceipt(ctx context.Context, id d.EventID, now time.Time) (bool, error) {
	result, err := s.DB.ExecContext(ctx, reuseReceiptSQL, pq.Array([]string{string(id)}), now)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

func (s *Store) Events(ctx context.Context, limit int, after *d.InboxEvent) ([]d.InboxEvent, error) {
	return s.ReadyEvents(ctx, limit, after, time.Now())
}

// ReadyEvents 跳过冷却中的回执及同目标后续代次。失败行仍然留在收件箱。
func (s *Store) ReadyEvents(ctx context.Context, limit int, after *d.InboxEvent, now time.Time) ([]d.InboxEvent, error) {
	var receivedAt *time.Time
	var eventID d.EventID
	var index int
	if after != nil {
		receivedAt, eventID, index = &after.ReceivedAt, after.ID, after.PageIndex
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT `+eventColumns+`,s.target_id, page_index, s.spec,s.applied_at IS NOT NULL,coalesce(s.dispatch_key,'') FROM discovery.inbox
 JOIN discovery.submissions s USING(task_id)
 WHERE s.batch_key IS NULL AND processed_at IS NULL AND dead_lettered_at IS NULL
 AND (apply_after IS NULL OR apply_after<=$5)
 AND NOT EXISTS (
 SELECT FROM discovery.inbox earlier JOIN discovery.submissions prev ON prev.task_id=earlier.task_id
 WHERE earlier.processed_at IS NULL AND earlier.dead_lettered_at IS NULL AND earlier.apply_after>$5
 AND (prev.target_id=s.target_id OR prev.task_id=s.task_id)
 AND (earlier.received_at,earlier.page_index,earlier.event_id)<(discovery.inbox.received_at,discovery.inbox.page_index,discovery.inbox.event_id))
 AND NOT EXISTS (SELECT 1 FROM discovery.inbox conflict WHERE conflict.task_id=discovery.inbox.task_id AND conflict.conflicting)
 AND ($2::timestamptz IS NULL OR (received_at,page_index,event_id)>($2,$3,$4)) ORDER BY received_at,page_index,event_id LIMIT $1`, limit, receivedAt, index, eventID, now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []d.InboxEvent
	for rows.Next() {
		var target *d.TargetID
		var raw []byte
		var pageIndex int
		var applied bool
		var batch d.WorkKey
		e, _, err := readEvent(rows, &target, &pageIndex, &raw, &applied, &batch)
		e.BatchKey = batch
		e.CheckDuplicate = applied
		if err != nil {
			return nil, err
		}
		spec, err := decodeSpec(raw)
		if err != nil {
			return nil, err
		}
		e.TargetID, e.Group, e.PageIndex = target, spec.Group, pageIndex
		if payload, ok := spec.Payload.(d.MetadataPayload); ok {
			e.MetadataPayload = &payload
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) MarkApplyFailure(ctx context.Context, id d.EventID, applyErr error, now time.Time) error {
	permanent := errors.Is(applyErr, d.ErrConflict) || errors.Is(applyErr, d.ErrStaleCandidate) || errors.Is(applyErr, d.ErrInvalidEvent)
	_, err := s.DB.ExecContext(ctx, `UPDATE discovery.inbox
 SET last_apply_error=$2, apply_failures=apply_failures+$3::boolean::int,
 retry_delay_seconds=least(30,greatest(1,retry_delay_seconds*2)),
 apply_after=$4::timestamptz+least(30,greatest(1,retry_delay_seconds*2))*interval '1 second',
 dead_lettered_at=CASE WHEN $3 AND apply_failures+1>=10 THEN clock_timestamp() END
 WHERE event_id=$1 AND processed_at IS NULL AND dead_lettered_at IS NULL`, id, applyErr.Error(), permanent, now)
	return err
}

func (s *Store) recovery(ctx context.Context, c *d.Candidate) error {
	c.IDs = c.IDs[:1]
	// 旧回执缺少补存明细时，按原作品重新获取。
	err := s.DB.QueryRowContext(ctx, `SELECT item->>'RecoveryRef'
 FROM discovery.inbox i JOIN discovery.submissions s USING(task_id)
 CROSS JOIN LATERAL jsonb_array_elements(i.facts->'recovery_items') item
 WHERE s.work_key=$1 AND i.processed_at IS NOT NULL AND i.facts ? 'items'
 AND (item->>'ProjectID')::bigint=$2 ORDER BY i.received_at,i.event_id LIMIT 1`, c.FailureKey, c.IDs[0]).Scan(&c.RecoveryRef)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	return err
}

// claimSets 在同一语句锁定、复核和领取集合，只有未领完的部分才新建待办。
func claimSets(ctx context.Context, tx *sql.Tx, parts []d.RescanPart, key d.WorkKey, band int, now time.Time, rescan bool) error {
	type selection struct {
		ID       d.SetID
		Due      time.Time
		Selected string
	}
	batch := make([]selection, 0, len(parts))
	for _, part := range parts {
		batch = append(batch, selection{part.SetID, part.Due, members(part.IDs)})
	}
	raw, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	var n int
	err = tx.QueryRowContext(ctx, `WITH locked AS MATERIALIZED (
 SELECT p.set_id,x."Selected" AS selected,p.members-x."Selected" AS rest,
 CASE WHEN p.members=x."Selected" THEN p.observations ELSE
 (SELECT jsonb_object_agg(key,value) FROM jsonb_each(p.observations) WHERE x."Selected" @> key::bigint) END AS chosen,
 (SELECT jsonb_object_agg(key,value) FROM jsonb_each(p.observations) WHERE NOT (x."Selected" @> key::bigint)) AS leftover
 FROM discovery.pending_ids p JOIN jsonb_to_recordset($1) AS x("ID" bigint,"Due" timestamptz,"Selected" int8multirange) ON p.set_id=x."ID"
 WHERE p.claimed_by IS NULL AND p.members @> x."Selected" AND (NOT $3::boolean OR
 (p.reason='inaccessible' AND p.next_check_at=x."Due" AND
 width_bucket(extract(epoch from ($4::timestamptz-p.last_inaccessible_at)),array[604800,2592000,7776000,15552000]::numeric[])=$5))
 ORDER BY p.set_id FOR UPDATE OF p),
 taken AS (UPDATE discovery.pending_ids p SET members=l.selected,observations=l.chosen,claimed_by=$2 FROM locked l WHERE p.set_id=l.set_id RETURNING p.*,l.rest,l.leftover),
 remaining AS (INSERT INTO discovery.pending_ids(origin_key,reason,members,inaccessible_since,last_inaccessible_at,rescan_round,retry_round,next_check_at,observations,last_failure_key)
 SELECT origin_key,reason,rest,inaccessible_since,last_inaccessible_at,rescan_round,retry_round,next_check_at,leftover,last_failure_key FROM taken WHERE NOT isempty(rest))
 SELECT count(*) FROM taken`, string(raw), key, rescan, now, band).Scan(&n)
	if err != nil {
		return err
	}
	if n != len(parts) {
		return d.ErrStaleCandidate
	}
	return nil
}
