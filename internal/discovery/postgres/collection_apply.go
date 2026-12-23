package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func (s *Store) ApplyCollection(ctx context.Context, event d.InboxEvent, result *d.CollectionResult, now time.Time) error {
	var checked map[d.TargetID]d.Generation
	if result != nil && result.Repair != nil && result.Repair.Verified != nil && *result.Repair.Verified && result.Receipt != nil {
		var err error
		checked, err = s.checkReferences(ctx, result.Repair.Asset, *result.Receipt)
		if err != nil {
			return err
		}
	}
	tx, err := locked(ctx, s.DB)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	sub, err := readSubmission(tx.QueryRowContext(ctx, `SELECT `+submissionColumns+` FROM discovery.submissions WHERE task_id=$1 FOR UPDATE`, event.TaskID))
	if err != nil {
		return err
	}
	stored, _, err := readEvent(tx.QueryRowContext(ctx, `SELECT `+eventColumns+` FROM discovery.inbox WHERE event_id=$1 FOR UPDATE`, event.ID))
	if err != nil {
		return err
	}
	if sub.Target == nil || !sameEvent(stored, event) {
		return d.ErrConflict
	}
	var conflict bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM discovery.inbox WHERE task_id=$1 AND conflicting)`, event.TaskID).Scan(&conflict); err != nil {
		return err
	}
	if conflict {
		return d.ErrConflict
	}
	if sub.AppliedAt != nil {
		if sub.Outcome == nil {
			return d.ErrConflict
		}
		if *sub.Outcome != d.OutcomeSuperseded {
			priorEvent, _, err := readEvent(tx.QueryRowContext(ctx, `SELECT `+eventColumns+` FROM discovery.inbox WHERE task_id=$1 AND facts ? 'collection'`, event.TaskID))
			if err != nil {
				return err
			}
			if !sameEvent(priorEvent, event) {
				return d.ErrConflict
			}
			var raw []byte
			if err = tx.QueryRowContext(ctx, `SELECT facts->'collection'->'Result' FROM discovery.inbox WHERE task_id=$1 AND facts ? 'collection'`, event.TaskID).Scan(&raw); err != nil {
				return err
			}
			var prior *d.CollectionResult
			if err = json.Unmarshal(raw, &prior); err != nil {
				return err
			}
			if !reflect.DeepEqual(prior, result) {
				return d.ErrConflict
			}
		}
		_, err = tx.ExecContext(ctx, `UPDATE discovery.inbox SET processed_at=coalesce(processed_at,$2) WHERE event_id=$1`, event.ID, now)
		if err != nil {
			return err
		}
		return tx.Commit()
	}
	var t collectionTarget
	var raw []byte
	t.id = sub.Target.TargetID
	err = tx.QueryRowContext(ctx, `SELECT project_id,retry_round,coalesce(checkpoint,'{}') FROM discovery.targets WHERE target_id=$1 AND generation=$2 FOR UPDATE`, t.id, sub.Target.Generation).Scan(&t.project, &t.retry, &raw)
	if err != nil {
		return err
	}
	if err = json.Unmarshal(raw, &t.state); err != nil {
		return err
	}
	if result != nil && result.ProjectID != t.project {
		return d.ErrConflict
	}
	facts := collectionFacts{Result: result}
	outcome := d.OutcomeUnknown
	status := d.TargetBlocked
	var next *time.Time
	var recovery *d.RecoveryRef
	at := event.Facts.OccurredAt
	if result != nil {
		if result.Receipt != nil && result.Recovery != nil || result.Receipt != nil && *result.Receipt == "" || result.Recovery != nil && *result.Recovery == "" {
			return d.ErrConflict
		}
		recovery = result.Recovery
		if recovery != nil {
			outcome = d.OutcomeSaveFailed
		}
		if (result.Archive != nil && sub.Spec.Group != d.GroupArchive) || (result.Comments != nil && sub.Spec.Group != d.GroupComments) || (result.Repair != nil && sub.Spec.Group != d.GroupRepair) {
			return d.ErrConflict
		}
		switch p := sub.Spec.Payload.(type) {
		case d.CommentsPayload:
			if page := result.Comments; page != nil {
				saved := result.Receipt != nil
				facts.Success = &saved
				if saved {
					c := t.state.Comments
					if c == nil {
						c = &d.CommentsCheckpoint{
							Stream: d.RootComments,
							PageNo: 1,
						}
					}
					updated, err := c.Advance(*page)
					if err != nil {
						return err
					}
					t.state.Comments = &updated
					status = d.TargetActive
					outcome = d.OutcomeSaved
					next = &now
					if updated.Finished {
						facts.From = c.CoveredAt
						facts.To = updated.CoveredAt
						facts.Added = c.AddedSoFar + page.Added
						var in d.CollectionInputs
						if facts.From != nil {
							if err = collectionHistory(ctx, tx, d.GroupComments, t.project, now, &in); err != nil {
								return err
							}
							if !facts.From.Before(now.Add(-30 * 24 * time.Hour)) {
								in.Days += facts.To.Sub(*facts.From).Hours() / 24
								in.Growth += facts.Added
							}
						}
						due := facts.To.Add(d.CommentInterval(in.Growth, in.Days))
						next = &due
					}
				}
			}
		case d.ArchivePayload:
			if result.Archive != nil && recovery != nil {
				facts.Success = new(false)
			}
			if a := result.Archive; a != nil && result.Receipt != nil {
				if !a.Version.Valid() || a.Complete && len(a.Missing) > 0 {
					return d.ErrConflict
				}
				if a.Complete || len(a.Missing) > 0 {
					facts.Success = &a.Complete
					facts.NewVersion, err = saveVersion(ctx, tx, t.project, *a, at, now)
					if err != nil {
						return err
					}
					status = d.TargetDone
					outcome = d.OutcomeSaved
				}
			}
		case d.RepairPayload:
			if r := result.Repair; r != nil {
				if r.Asset != p.AssetMD5Ext {
					return d.ErrConflict
				}
				if r.Verified != nil {
					facts.Success = r.Verified
					if *r.Verified {
						if result.Receipt == nil {
							return d.ErrConflict
						}
						if err = finishRepair(ctx, tx, r.Asset, at, checked); err != nil {
							return err
						}
						if generation, ok := checked[t.id]; ok && generation == sub.Target.Generation {
							status = d.TargetDone
						}
						outcome = d.OutcomeSaved
					} else {
						if !r.Reason.Valid() {
							return d.ErrConflict
						}
						t.state.Reason = r.Reason
						if p.RecoveryRef == nil {
							t.state.Round++
						}
						outcome = d.OutcomeSaveFailed
					}
				}
			}
		}
	}
	if outcome == d.OutcomeSaved {
		recovery = nil
		t.retry = 0
	} else {
		t.retry, next, err = s.retryTime(t.retry, at)
		if err != nil {
			return err
		}
	}
	// 旧检查完成时，保留执行期间收到的更新观察。
	if p, ok := sub.Spec.Payload.(d.ArchivePayload); ok && p.VersionKey != d.VersionKey("obs:"+t.state.Observation) {
		status = d.TargetActive
		next = &now
		recovery = nil
		t.retry = 0
	}
	state, err := json.Marshal(t.state)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE discovery.targets SET checkpoint=$2,status=$3,next_check_at=$4,recovery_ref=$5,retry_round=$6,
 last_success_at=CASE WHEN $7 AND $3<>'blocked' THEN $8 ELSE last_success_at END WHERE target_id=$1`, t.id, string(state), status, next, recovery, t.retry, outcome == d.OutcomeSaved, at)
	if err != nil {
		return err
	}
	var usage any
	if event.Facts.ActualUsage != nil {
		b, err := json.Marshal(usageOut(*event.Facts.ActualUsage))
		if err != nil {
			return err
		}
		usage = string(b)
	}
	_, err = tx.ExecContext(ctx, `UPDATE discovery.submissions SET outcome=$2,actual_usage=$3,actual_duration_ms=$4,applied_at=$5 WHERE task_id=$1`, event.TaskID, outcome, usage, event.Facts.ActualDurationMS, now)
	if err != nil {
		return err
	}
	b, err := json.Marshal(facts)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE discovery.inbox SET processed_at=$2,result_at=$3,facts=jsonb_set(facts,'{collection}',$4::jsonb),has_confirmed=$5,all_resolved=$6 WHERE event_id=$1`, event.ID, now, at, string(b), facts.Success != nil, outcome == d.OutcomeSaved)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func saveVersion(ctx context.Context, tx *sql.Tx, id d.ProjectID, a d.ArchiveResult, at, now time.Time) (bool, error) {
	key := "sha256:" + string(a.Version)
	var known bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM discovery.targets WHERE project_id=$1 AND task_type=$2 AND item_key=$3 AND last_success_at IS NOT NULL)`, id, d.TaskArchive, key).Scan(&known)
	if err != nil {
		return false, err
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO discovery.targets AS t(project_id,task_type,item_key,applied_version_id,status,last_success_at,last_observed_at)
 VALUES($1,$2,$3,CASE WHEN $5 THEN $4::text END,CASE WHEN $5 THEN 'done' ELSE 'blocked' END,CASE WHEN $5 THEN $6::timestamptz END,$6)
 ON CONFLICT(project_id,task_type,item_key) DO UPDATE SET status=excluded.status,applied_version_id=excluded.applied_version_id,last_success_at=coalesce(excluded.last_success_at,t.last_success_at),last_observed_at=excluded.last_observed_at
 WHERE t.last_observed_at<excluded.last_observed_at`, id, d.TaskArchive, key, a.Version, a.Complete, at)
	if err != nil {
		return false, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return false, nil
	}
	for _, asset := range a.Missing {
		if asset == "" {
			return false, d.ErrConflict
		}
		state := collectionState{
			Asset:   asset,
			Version: a.Version,
			Reason:  a.Errors[asset],
			Round:   1,
		}
		var due *time.Time
		if state.Reason.Valid() {
			due = &now
		}
		b, err := json.Marshal(state)
		if err != nil {
			return false, err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO discovery.targets AS t(project_id,task_type,item_key,status,checkpoint,next_check_at)
 VALUES($1,$2,$3,'active',$4,$5) ON CONFLICT(project_id,task_type,item_key) DO UPDATE SET status='active',checkpoint=excluded.checkpoint,next_check_at=excluded.next_check_at
 WHERE t.status='done' OR (t.next_check_at IS NULL AND t.generation=0)`, id, d.TaskRepair, string(a.Version)+":"+string(asset), string(b), due)
		if err != nil {
			return false, err
		}
	}
	return a.Complete && !known, nil
}

func (s *Store) checkReferences(ctx context.Context, asset d.AssetMD5Ext, receipt d.ReceiptRef) (map[d.TargetID]d.Generation, error) {
	type reference struct {
		id         d.TargetID   // 需要核对的文件目标
		generation d.Generation // 核对时的代次
		project    d.ProjectID  // 所属作品
		version    d.VersionID  // 所属版本
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT target_id,generation,project_id,checkpoint->>'Version' FROM discovery.targets
 WHERE task_type=$1 AND checkpoint->>'Asset'=$2 AND status<>'done'`, d.TaskRepair, asset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var refs []reference
	for rows.Next() {
		var r reference
		if err = rows.Scan(&r.id, &r.generation, &r.project, &r.version); err != nil {
			return nil, err
		}
		refs = append(refs, r)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	checked := make(map[d.TargetID]d.Generation)
	if s.VerifyReference != nil {
		for _, r := range refs {
			ok, err := s.VerifyReference(ctx, r.project, r.version, asset, receipt)
			if err != nil {
				return nil, err
			}
			if ok {
				checked[r.id] = r.generation
			}
		}
	}
	return checked, nil
}

// 查凭证期间新增的引用保留待核对状态，不能根据同名文件推断完整。
func finishRepair(ctx context.Context, tx *sql.Tx, asset d.AssetMD5Ext, at time.Time, checked map[d.TargetID]d.Generation) error {
	_, err := tx.ExecContext(ctx, `UPDATE discovery.targets SET status='blocked',next_check_at=NULL
 WHERE task_type=$1 AND checkpoint->>'Asset'=$2 AND status<>'done'`, d.TaskRepair, asset)
	if err != nil {
		return err
	}
	for id, generation := range checked {
		_, err = tx.ExecContext(ctx, `UPDATE discovery.targets SET status='done',last_success_at=$3,recovery_ref=NULL
 WHERE target_id=$1 AND generation=$2 AND checkpoint->>'Asset'=$4`, id, generation, at, asset)
		if err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE discovery.targets v SET status='done',last_success_at=$1,last_observed_at=greatest(v.last_observed_at,$1),applied_version_id=substring(v.item_key FROM 8)
 WHERE v.task_type=$2 AND v.status='blocked' AND v.item_key LIKE 'sha256:%'
 AND EXISTS (SELECT 1 FROM discovery.targets r WHERE r.project_id=v.project_id AND r.task_type=$3 AND r.checkpoint->>'Version'=substring(v.item_key FROM 8) AND r.checkpoint->>'Asset'=$4)
 AND NOT EXISTS (SELECT 1 FROM discovery.targets r WHERE r.project_id=v.project_id AND r.task_type=$3 AND r.checkpoint->>'Version'=substring(v.item_key FROM 8) AND r.status<>'done')`, at, d.TaskArchive, d.TaskRepair, asset)
	return err
}
