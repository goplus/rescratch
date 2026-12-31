package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/lib/pq"
)

func sameCollectionResult(a, b *d.CollectionResult) bool {
	if a == nil || b == nil || a.Comments == nil || b.Comments == nil {
		return reflect.DeepEqual(a, b)
	}
	x, y := *a, *b
	left, right := *x.Comments, *y.Comments
	if !left.SampledAt.Equal(right.SampledAt) {
		return false
	}
	left.SampledAt, right.SampledAt = time.Time{}, time.Time{}
	x.Comments, y.Comments = &left, &right
	return reflect.DeepEqual(x, y)
}

func (s *Store) ApplyCollection(ctx context.Context, event d.InboxEvent, result *d.CollectionResult, now time.Time) error {
	return s.applyCollection(ctx, event, result, now, nil, nil)
}

// 核对共享文件凭证前释放事务，返回后重新校验原单、回执及代次。
func (s *Store) applyCollection(ctx context.Context, event d.InboxEvent, result *d.CollectionResult, now time.Time, checked map[d.TargetID]referenceCheck, late map[d.AssetMD5Ext]bool) error {
	// 评论只更新单个目标。原单、回执和目标行均在事务内锁定。
	tx, recordLock, err := s.beginWrite(ctx, event.Group != d.GroupComments)
	if err != nil {
		return err
	}
	defer recordLock()
	defer tx.Rollback()
	sub, err := readSubmission(tx.QueryRowContext(ctx, `SELECT `+submissionColumns+` FROM discovery.submissions WHERE task_id=$1 FOR UPDATE`, event.TaskID))
	if err != nil {
		return err
	}
	stored, _, err := readEvent(tx.QueryRowContext(ctx, `SELECT `+eventColumns+` FROM discovery.inbox WHERE event_id=$1 FOR UPDATE`, event.ID))
	if err != nil {
		return err
	}
	if sub.Target == nil || !sameEvent(stored, event) || event.Group == d.GroupComments && sub.Spec.Group != d.GroupComments {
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
			if !sameCollectionResult(prior, result) {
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
	err = tx.QueryRowContext(ctx, `SELECT project_id,retry_round,coalesce(checkpoint,'{}'),generation FROM discovery.targets WHERE target_id=$1 FOR UPDATE`, t.id).Scan(&t.project, &t.retry, &raw, &t.generation)
	if err != nil {
		return err
	}
	if err = json.Unmarshal(raw, &t.state); err != nil {
		return err
	}
	if result != nil && result.ProjectID != t.project {
		return d.ErrConflict
	}
	if t.generation != sub.Target.Generation {
		if sub.Spec.Group != d.GroupRepair || t.generation < sub.Target.Generation {
			return d.ErrConflict
		}
		return settleCollection(ctx, tx, sub, t.project, event, d.OutcomeSuperseded, collectionFacts{}, now)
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
		if result.AvatarUserID != 0 && t.state.Avatar == nil {
			return d.ErrConflict
		}
		switch p := sub.Spec.Payload.(type) {
		case d.AvatarPayload:
			if t.state.Avatar == nil || *t.state.Avatar != p || result.AvatarUserID != p.UserID || result.Repair != nil || recovery != nil {
				return d.ErrConflict
			}
			if result.Receipt != nil {
				if string(*result.Receipt) != fmt.Sprintf("avatar:%d", p.UserID) {
					return d.ErrConflict
				}
				facts.Success = new(true)
				status = d.TargetDone
				outcome = d.OutcomeSaved
			}
		case d.CommentsPayload:
			if page := result.Comments; page != nil {
				facts.PageAdded = page.Added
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
							// 只汇总本作品的完整覆盖时段，不在锁内读取全组样本。
							err = tx.QueryRowContext(ctx, `SELECT coalesce(sum((f->>'Added')::bigint),0),
 coalesce(sum(extract(epoch FROM ((f->>'To')::timestamptz-(f->>'From')::timestamptz)))/86400,0)
 FROM discovery.collection_facts cf
 CROSS JOIN LATERAL (SELECT jsonb_build_object('Added', cf.added, 'From', cf.from_at, 'To', cf.to_at) AS f) data
 WHERE cf.project_id=$1 AND cf.group_name='scratch-comments' AND NOT cf.conflicted
 AND cf.occurred_at>=$2 AND cf.occurred_at<$3 AND cf.applied_at<=$3
 AND (f->>'From')::timestamptz>=$2 AND (f->>'To')::timestamptz<$3
`, t.project, now.Add(-30*24*time.Hour), now).Scan(&in.Growth, &in.Days)
							if err != nil {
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
				if !a.Version.Valid() || a.OnDemand && !a.SourceReady() || a.Complete && len(a.Missing) > 0 {
					return d.ErrConflict
				}
				if a.SourceReady() || len(a.Missing) > 0 {
					facts.Success = new(a.SourceReady())
					manifest := *a
					if len(a.Missing) > 0 && s.VerifyReferences != nil {
						if late == nil {
							receipts, err := recentRepairs(ctx, tx, a.Missing, at)
							if err != nil {
								return err
							}
							if len(receipts) > 0 {
								if err := tx.Rollback(); err != nil {
									return err
								}
								recordLock()
								key := AssetReference{Project: t.project, Version: a.Version}
								late = make(map[d.AssetMD5Ext]bool)
								for asset, receipt := range receipts {
									verified, err := s.VerifyReferences(ctx, []AssetReference{key}, asset, receipt)
									if err != nil {
										return err
									}
									late[asset] = verified[key]
								}
								return s.applyCollection(ctx, event, result, now, nil, late)
							}
						} else {
							// 回执和样本保留原始清单，仅对当前作品、版本已经确认的引用消除缺件。
							manifest.Missing = slices.DeleteFunc(slices.Clone(a.Missing), func(asset d.AssetMD5Ext) bool { return late[asset] })
							manifest.Complete = len(manifest.Missing) == 0
						}
					}
					written, err := saveVersion(ctx, tx, t.project, manifest, at, now)
					if err != nil {
						return err
					}
					status = d.TargetDone
					if !written {
						status = d.TargetActive
						next = &now
					}
					outcome = d.OutcomeSaved
				}
			}
		case d.RepairPayload:
			if r := result.Repair; r != nil {
				if r.Asset != p.AssetMD5Ext || p.ProjectID != t.project || t.state.Asset != r.Asset || d.VersionKey(t.state.Version) != p.VersionKey {
					return d.ErrConflict
				}
				if r.Verified != nil {
					facts.Success = r.Verified
					if *r.Verified {
						if result.Receipt == nil {
							return d.ErrConflict
						}
						if checked == nil {
							if fromResult, complete := referenceChecksFromResult(ctx, tx, r); complete {
								if err = finishRepair(ctx, tx, r.Asset, at, fromResult); err != nil {
									return err
								}
								if ref := fromResult[t.id]; ref.verified && ref.generation == sub.Target.Generation {
									status = d.TargetDone
								} else {
									status = d.TargetBlocked
									retryAt := at.Add(24 * time.Hour)
									next = &retryAt
								}
								outcome = d.OutcomeSaved
								break
							}
							if err = tx.Rollback(); err != nil {
								return err
							}
							recordLock()
							refs, err := s.checkReferences(ctx, r.Asset, *result.Receipt)
							if err != nil {
								return err
							}
							return s.applyCollection(ctx, event, result, now, refs, nil)
						}
						if err = finishRepair(ctx, tx, r.Asset, at, checked); err != nil {
							return err
						}
						if ref := checked[t.id]; ref.verified && ref.generation == sub.Target.Generation {
							status = d.TargetDone
						} else {
							status = d.TargetBlocked
							retryAt := at.Add(24 * time.Hour)
							next = &retryAt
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
	return settleCollection(ctx, tx, sub, t.project, event, outcome, facts, now)
}

func settleCollection(ctx context.Context, tx *sql.Tx, sub d.Submission, project d.ProjectID, event d.InboxEvent, outcome d.Outcome, facts collectionFacts, now time.Time) error {
	at := event.Facts.OccurredAt
	var usage any
	if event.Facts.ActualUsage != nil {
		b, err := json.Marshal(usageOut(*event.Facts.ActualUsage))
		if err != nil {
			return err
		}
		usage = string(b)
	}
	_, err := tx.ExecContext(ctx, `UPDATE discovery.submissions SET outcome=$2,actual_usage=$3,actual_duration_ms=$4,applied_at=$5 WHERE task_id=$1`, event.TaskID, outcome, usage, event.Facts.ActualDurationMS, now)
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
	sub.Outcome = &outcome
	if err = recordUsageSample(ctx, tx, sub, event, now, outcome == d.OutcomeSaved); err != nil {
		return err
	}
	if err = recordCollectionFact(ctx, tx, sub, project, event, facts, now); err != nil {
		return err
	}
	return tx.Commit()
}

// 归档重试可能晚于其他作品的共享素材修复。凭证只触发复核，不能单凭文件名判定成功。
func recentRepairs(ctx context.Context, tx *sql.Tx, missing []d.AssetMD5Ext, at time.Time) (map[d.AssetMD5Ext]d.ReceiptRef, error) {
	rows, err := tx.QueryContext(ctx, `SELECT DISTINCT ON (facts#>>'{collection,Result,Repair,Asset}')
 facts#>>'{collection,Result,Repair,Asset}',facts#>>'{collection,Result,Receipt}'
 FROM discovery.inbox WHERE result_at>=$1 AND NOT conflicting
 AND facts#>>'{collection,Result,Repair,Verified}'='true'
 AND facts#>>'{collection,Result,Receipt}' IS NOT NULL
 AND facts#>>'{collection,Result,Repair,Asset}'=ANY($2)
 ORDER BY facts#>>'{collection,Result,Repair,Asset}',result_at DESC`, at, pq.Array(missing))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[d.AssetMD5Ext]d.ReceiptRef)
	for rows.Next() {
		var asset d.AssetMD5Ext
		var receipt d.ReceiptRef
		if err := rows.Scan(&asset, &receipt); err != nil {
			return nil, err
		}
		out[asset] = receipt
	}
	return out, rows.Err()
}

func saveVersion(ctx context.Context, tx *sql.Tx, id d.ProjectID, a d.ArchiveResult, at, now time.Time) (bool, error) {
	key := "sha256:" + string(a.Version)
	res, err := tx.ExecContext(ctx, `INSERT INTO discovery.targets AS t(project_id,task_type,item_key,applied_version_id,status,last_success_at,last_observed_at)
 VALUES($1,$2,$3,CASE WHEN $5 THEN $4::text END,CASE WHEN $5 THEN 'done' ELSE 'blocked' END,CASE WHEN $5 THEN $6::timestamptz END,$6)
 ON CONFLICT(project_id,task_type,item_key) DO UPDATE SET status=excluded.status,applied_version_id=excluded.applied_version_id,last_success_at=coalesce(excluded.last_success_at,t.last_success_at),last_observed_at=excluded.last_observed_at
 WHERE t.last_observed_at<excluded.last_observed_at`, id, d.TaskArchive, key, a.Version, a.SourceReady(), at)
	if err != nil {
		return false, err
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		return false, err
	}
	// 完整和部分清单都替换同作品同版本的缺件集合。递增代次使旧回执失效。
	missing, err := json.Marshal(append([]d.AssetMD5Ext{}, a.Missing...))
	if err != nil {
		return false, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE discovery.targets SET status='done',next_check_at=NULL,recovery_ref=NULL,retry_round=0,generation=generation+1
 WHERE project_id=$1 AND task_type=$2 AND checkpoint ? 'Version' AND checkpoint->>'Version'=$3 AND status<>'done'
 AND NOT ($4::jsonb ? (checkpoint->>'Asset'))`, id, d.TaskRepair, a.Version, string(missing))
	if err != nil {
		return false, err
	}
	seen := make(map[d.AssetMD5Ext]bool)
	for _, asset := range a.Missing {
		if seen[asset] {
			continue
		}
		seen[asset] = true
		key := d.RepairItem(a.Version, asset)
		if key == "" {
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
 WHERE t.status='done' OR (t.next_check_at IS NULL AND t.generation=0)`, id, d.TaskRepair, key, string(b), due)
		if err != nil {
			return false, err
		}
	}
	return true, nil
}

type referenceCheck struct {
	generation d.Generation
	verified   bool
}

// referenceChecksFromResult consumes Executor's逐版本核验结果 when it covers every
// active repair target for the shared asset. Incomplete results fall back to the
// Archive verifier below so a partial result cannot close unrelated targets.
func referenceChecksFromResult(ctx context.Context, tx *sql.Tx, result *d.RepairResult) (map[d.TargetID]referenceCheck, bool) {
	if len(result.References) == 0 {
		return nil, false
	}
	rows, err := tx.QueryContext(ctx, `SELECT target_id,generation,project_id,checkpoint->>'Version'
 FROM discovery.targets WHERE task_type=$1 AND checkpoint ? 'Asset' AND checkpoint->>'Asset'=$2 AND status<>'done'`, d.TaskRepair, result.Asset)
	if err != nil {
		return nil, false
	}
	defer rows.Close()
	type targetRef struct {
		id         d.TargetID
		generation d.Generation
		project    d.ProjectID
		version    d.VersionID
	}
	var targets []targetRef
	for rows.Next() {
		var v targetRef
		if rows.Scan(&v.id, &v.generation, &v.project, &v.version) != nil {
			return nil, false
		}
		targets = append(targets, v)
	}
	if rows.Err() != nil {
		return nil, false
	}
	got := make(map[string]bool, len(result.References))
	for _, ref := range result.References {
		got[fmt.Sprintf("%d:%s", ref.ProjectID, ref.VersionID)] = ref.Resolved
	}
	checked := make(map[d.TargetID]referenceCheck, len(targets))
	for _, target := range targets {
		resolved, ok := got[fmt.Sprintf("%d:%s", target.project, target.version)]
		if !ok {
			return nil, false
		}
		checked[target.id] = referenceCheck{generation: target.generation, verified: resolved}
	}
	return checked, true
}

func (s *Store) checkReferences(ctx context.Context, asset d.AssetMD5Ext, receipt d.ReceiptRef) (map[d.TargetID]referenceCheck, error) {
	type reference struct {
		id         d.TargetID   // 需要核对的文件目标
		generation d.Generation // 核对时的代次
		AssetReference
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT target_id,generation,project_id,checkpoint->>'Version' FROM discovery.targets
 WHERE task_type=$1 AND checkpoint ? 'Asset' AND checkpoint->>'Asset'=$2 AND status<>'done'`, d.TaskRepair, asset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var refs []reference
	for rows.Next() {
		var r reference
		if err = rows.Scan(&r.id, &r.generation, &r.Project, &r.Version); err != nil {
			return nil, err
		}
		refs = append(refs, r)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	checked := make(map[d.TargetID]referenceCheck)
	if s.VerifyReferences == nil && len(refs) > 0 {
		return nil, errors.New("archive reference verifier unavailable")
	}
	for batch := range slices.Chunk(refs, 100) {
		keys := make([]AssetReference, len(batch))
		for i, r := range batch {
			keys[i] = r.AssetReference
		}
		verified, err := s.VerifyReferences(ctx, keys, asset, receipt)
		if err != nil {
			return nil, err
		}
		for _, r := range batch {
			checked[r.id] = referenceCheck{r.generation, verified[r.AssetReference]}
		}
	}
	return checked, nil
}

// 查凭证期间新增的引用保留待核对状态，不能根据同名文件推断完整。
func finishRepair(ctx context.Context, tx *sql.Tx, asset d.AssetMD5Ext, at time.Time, checked map[d.TargetID]referenceCheck) error {
	for id, ref := range checked {
		_, err := tx.ExecContext(ctx, `UPDATE discovery.targets SET status=CASE WHEN $5 THEN 'done' ELSE 'blocked' END,
 next_check_at=CASE WHEN $5 THEN NULL::timestamptz ELSE $3::timestamptz + interval '24 hours' END,last_success_at=CASE WHEN $5 THEN $3::timestamptz ELSE last_success_at END,recovery_ref=NULL
 WHERE target_id=$1 AND generation=$2 AND checkpoint->>'Asset'=$4 AND status<>'done'`, id, ref.generation, at, asset, ref.verified)
		if err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `UPDATE discovery.targets v SET status='done',last_success_at=$1,last_observed_at=greatest(v.last_observed_at,$1),applied_version_id=substring(v.item_key FROM 8)
 WHERE v.task_type=$2 AND v.status='blocked' AND v.item_key LIKE 'sha256:%'
 AND EXISTS (SELECT 1 FROM discovery.targets r WHERE r.project_id=v.project_id AND r.task_type=$3 AND r.checkpoint ? 'Version' AND r.checkpoint->>'Version'=substring(v.item_key FROM 8) AND r.checkpoint->>'Asset'=$4)
 AND NOT EXISTS (SELECT 1 FROM discovery.targets r WHERE r.project_id=v.project_id AND r.task_type=$3 AND r.checkpoint ? 'Version' AND r.checkpoint->>'Version'=substring(v.item_key FROM 8) AND r.status<>'done')`, at, d.TaskArchive, d.TaskRepair, asset)
	return err
}
