package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	d "github.com/goplus/rescratch/internal/discovery"
)

var _ d.BatchStore = (*Store)(nil)

func (s *Store) StageBatch(b *d.DispatchBatch) d.Repository {
	local := *s
	local.batch = b
	return &local
}

// 与领取同一事务核验封批状态。竞争者不能在 Core 已看到任务后继续添加成员。
func (s *Store) checkBatch(ctx context.Context, tx *sql.Tx, g d.Group) error {
	var key d.WorkKey
	var sealed bool
	var count int
	err := tx.QueryRowContext(ctx, `SELECT work_key,sealed,member_count FROM discovery.dispatch_batches WHERE group_name=$1 AND task_id IS NULL AND NOT rejected FOR UPDATE`, g).Scan(&key, &sealed, &count)
	if errors.Is(err, sql.ErrNoRows) && s.batch == nil {
		return nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if errors.Is(err, sql.ErrNoRows) || s.batch == nil || key != s.batch.Key || sealed || count != len(s.batch.Members) {
		return d.ErrStaleCandidate
	}
	return nil
}

func (s *Store) OpenBatch(ctx context.Context, g d.Group, create bool, now time.Time) (*d.DispatchBatch, error) {
	if create {
		task, _ := g.TaskType()
		_, err := s.DB.ExecContext(ctx, `INSERT INTO discovery.dispatch_batches(work_key,group_name)
 SELECT $1,$2 WHERE NOT EXISTS(SELECT FROM discovery.submissions WHERE task_id IS NULL AND applied_at IS NULL AND batch_key IS NULL AND spec->>'group'=$2)
 AND EXISTS(SELECT FROM discovery.targets t WHERE task_type=$3 AND next_check_at<=$4
 AND NOT EXISTS(SELECT FROM discovery.submissions s WHERE s.target_id=t.target_id AND s.applied_at IS NULL))
 ON CONFLICT DO NOTHING`, "batch/"+uuid.NewString(), g, task, now)
		if err != nil {
			return nil, err
		}
	}
	b := new(d.DispatchBatch)
	err := s.DB.QueryRowContext(ctx, `SELECT work_key,sealed,retry_at FROM discovery.dispatch_batches WHERE group_name=$1 AND task_id IS NULL AND NOT rejected`, g).Scan(&b.Key, &b.Sealed, &b.RetryAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	b.Members, err = s.DispatchMembers(ctx, b.Key)
	return b, err
}

func (s *Store) DispatchMembers(ctx context.Context, key d.WorkKey) ([]d.Submission, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT `+submissionColumns+` FROM discovery.submissions WHERE batch_key=$1 ORDER BY work_key`, key)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var members []d.Submission
	for rows.Next() {
		sub, err := readSubmission(rows)
		if err != nil {
			return nil, err
		}
		members = append(members, sub)
	}
	return members, rows.Err()
}

func (s *Store) SealBatch(ctx context.Context, b *d.DispatchBatch) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var g d.Group
	err = tx.QueryRowContext(ctx, `UPDATE discovery.dispatch_batches SET sealed=true WHERE work_key=$1 AND NOT sealed RETURNING group_name`, b.Key).Scan(&g)
	if err != nil {
		return err
	}
	var n int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM discovery.submissions WHERE batch_key=$1`, b.Key).Scan(&n); err != nil {
		return err
	}
	if n != len(b.Members) {
		return d.ErrStaleCandidate
	}
	if n == 0 {
		_, err = tx.ExecContext(ctx, `DELETE FROM discovery.dispatch_batches WHERE work_key=$1`, b.Key)
	} else {
		// 头记录只参与 Core 受理、订阅和缺口恢复；业务进度属于成员记录。
		spec, errSpec := b.Spec()
		if errSpec != nil {
			return errSpec
		}
		raw, errSpec := encodeSpec(spec)
		if errSpec != nil {
			return errSpec
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO discovery.submissions(work_key,dispatch_key,spec,estimate,created_at)
 SELECT $1,$1,$2, jsonb_build_object('formula','batch.v1','as_of',min(created_at),'inputs',jsonb_build_object('Objects',count(*))),min(created_at) FROM discovery.submissions WHERE batch_key=$1`, b.Key, string(raw))
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) BindBatch(ctx context.Context, f d.Feedback, now time.Time) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var task *d.TaskID
	var rejected bool
	if err = tx.QueryRowContext(ctx, `SELECT task_id,rejected FROM discovery.dispatch_batches WHERE work_key=$1 AND sealed FOR UPDATE`, f.WorkKey).Scan(&task, &rejected); err != nil {
		return err
	}
	if task != nil || rejected {
		if task != nil && *task == f.TaskID || rejected && f.Kind == d.Rejected {
			return nil
		}
		return d.ErrConflict
	}
	switch f.Kind {
	case d.Accepted:
		_, err = tx.ExecContext(ctx, `UPDATE discovery.submissions SET task_id=CASE WHEN work_key=$1 THEN $2 ELSE 'member/'||work_key END WHERE work_key=$1 OR batch_key=$1`, f.WorkKey, f.TaskID)
	case d.Rejected:
		_, err = tx.ExecContext(ctx, `WITH blocked AS (UPDATE discovery.submissions SET outcome='rejected',applied_at=$2,rejection_reason=$3 WHERE batch_key=$1 AND applied_at IS NULL RETURNING target_id,generation)
 UPDATE discovery.targets t SET next_check_at=NULL,status='blocked' FROM blocked b WHERE t.target_id=b.target_id AND t.generation=b.generation`, f.WorkKey, now, f.Reason)
		if err == nil {
			_, err = tx.ExecContext(ctx, `UPDATE discovery.submissions SET rejection_reason=$2,applied_at=$3 WHERE work_key=$1`, f.WorkKey, f.Reason, now)
		}
	case d.QueueFull:
	default:
		return d.ErrConflict
	}
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE discovery.dispatch_batches SET task_id=nullif($2,''),retry_at=$3,rejected=$4 WHERE work_key=$1`, f.WorkKey, f.TaskID, f.RetryAt, f.Kind == d.Rejected)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) FinishDispatch(ctx context.Context, event d.InboxEvent, now time.Time) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var applied bool
	if err = tx.QueryRowContext(ctx, `SELECT applied_at IS NOT NULL FROM discovery.submissions WHERE dispatch_key=$1 AND task_id=$2 FOR UPDATE`, event.BatchKey, event.TaskID).Scan(&applied); err != nil {
		return err
	}
	if applied {
		prior, _, err := readEvent(tx.QueryRowContext(ctx, `SELECT `+eventColumns+` FROM discovery.inbox WHERE task_id=$1 AND processed_at IS NOT NULL AND result_at IS NOT NULL LIMIT 1`, event.TaskID))
		if err != nil {
			return err
		}
		if !sameEvent(prior, event) {
			return d.ErrConflict
		}
		if _, err = tx.ExecContext(ctx, `UPDATE discovery.inbox SET processed_at=coalesce(processed_at,$2) WHERE event_id=$1`, event.ID, now); err != nil {
			return err
		}
		return tx.Commit()
	}
	var usage any
	if event.Facts.ActualUsage != nil {
		raw, err := json.Marshal(usageOut(*event.Facts.ActualUsage))
		if err != nil {
			return err
		}
		usage = string(raw)
	}
	res, err := tx.ExecContext(ctx, `UPDATE discovery.submissions SET applied_at=coalesce(applied_at,$3),actual_usage=$4,actual_duration_ms=$5 WHERE work_key=$1 AND task_id=$2 AND NOT EXISTS(SELECT FROM discovery.submissions WHERE batch_key=$1 AND applied_at IS NULL)`, event.BatchKey, event.TaskID, now, usage, event.Facts.ActualDurationMS)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return d.ErrConflict
	}
	_, err = tx.ExecContext(ctx, `UPDATE discovery.inbox SET processed_at=$2,result_at=$3 WHERE event_id=$1`, event.ID, now, event.Facts.OccurredAt)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// 每段先整体收件。成功复访走集合写入，补存、不可访问和冲突沿用单目标校验与补偿。
func (s *Store) ApplyMembers(ctx context.Context, events []d.InboxEvent, items []d.MetadataResult, detail []*d.CollectionResult, track []d.TaskType, now time.Time) error {
	if err := s.receive(ctx, nil, d.EventPage{Events: events}, now); err != nil {
		return err
	}
	if len(detail) > 1 && (events[0].Group == d.GroupArchive || events[0].Group == d.GroupComments) {
		if err := s.ApplyCollections(ctx, events, detail, now); err == nil {
			return nil
		}
	}
	if len(items) > 1 {
		var accepted []d.InboxEvent
		var saved []d.MetadataResult
		var retry []int
		for i, item := range items {
			if events[i].TaskStatus == d.TaskSucceeded && (item.Outcome == d.OutcomeSaved || item.Outcome == d.OutcomeUnchanged) {
				accepted = append(accepted, events[i])
				saved = append(saved, item)
			} else {
				retry = append(retry, i)
			}
		}
		if len(saved) > 0 {
			if err := s.applySaved(ctx, accepted, saved, track, now); err == nil {
				var failures error
				for _, i := range retry {
					failures = errors.Join(failures, s.Apply(ctx, events[i], items[i:i+1], track, now))
				}
				return failures
			} else if !errors.Is(err, d.ErrStaleCandidate) {
				return err
			}
		}
	}
	var failures error
	for i, event := range events {
		var err error
		if len(items) > 0 {
			err = s.Apply(ctx, event, items[i:i+1], track, now)
		} else {
			err = s.ApplyCollection(ctx, event, detail[i], now)
		}
		if err != nil {
			failures = errors.Join(failures, fmt.Errorf("member %s: %w", event.ID, err))
		}
	}
	return failures
}

// 只有 Core 明确回复队列满，才允许在重发前取消已失效的整张原单。
// 成员的到期时间保留，可用目标以新代次重组。清空 retry_at 后失联则仅按原键确认。
func (s *Store) PrepareBatch(ctx context.Context, key d.WorkKey, now time.Time) (bool, error) {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var stale bool
	err = tx.QueryRowContext(ctx, `UPDATE discovery.dispatch_batches b SET retry_at=NULL
 WHERE work_key=$1 AND retry_at<=$2 AND sealed AND task_id IS NULL AND NOT rejected
 RETURNING EXISTS(SELECT FROM discovery.submissions s JOIN discovery.targets t USING(target_id)
 WHERE s.batch_key=b.work_key AND (s.generation<>t.generation OR
 (t.task_type='scratch.comments.page.v1' AND t.recovery_ref IS NULL AND EXISTS(
 SELECT FROM discovery.pending_ids p WHERE p.inaccessible_since IS NOT NULL AND p.members @> t.project_id))))`, key, now).Scan(&stale)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if stale {
		if _, err = tx.ExecContext(ctx, `UPDATE discovery.submissions SET rejection_reason='discovery_target_unavailable',applied_at=$2,
 outcome=CASE WHEN target_id IS NOT NULL THEN 'rejected' END WHERE work_key=$1 OR batch_key=$1`, key, now); err != nil {
			return false, err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE discovery.dispatch_batches SET rejected=true WHERE work_key=$1`, key); err != nil {
			return false, err
		}
	}
	return !stale, tx.Commit()
}
