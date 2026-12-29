package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"reflect"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

type collectionState struct {
	Avatar      *d.AvatarPayload      `json:",omitempty"`
	Observation d.ObservationRef      `json:",omitempty"` // 下一次要核对的观察
	Comments    *d.CommentsCheckpoint `json:",omitempty"` // 最近已保存页的位置
	Version     d.VersionID           `json:",omitempty"` // 缺件对应的源码版本
	Asset       d.AssetMD5Ext         `json:",omitempty"` // 跨作品合并修复的文件
	Reason      d.RepairReason        `json:",omitempty"` // 文件级失败原因
	Round       d.RepairRound         `json:",omitempty"` // 已领取或待领取的修复轮次
}

type collectionTarget struct {
	modified   *time.Time      // 上游修改时间
	observed   time.Time       // 本次观察时间
	id         d.TargetID      // 待领取目标
	project    d.ProjectID     // 所属作品
	generation d.Generation    // 当前代次
	retry      d.RetryRound    // 已安排的补查轮次
	recovery   *d.RecoveryRef  // 仅补存时的结果引用
	due        time.Time       // 最早允许执行时间
	state      collectionState // 当前进度
}

func (s *Store) ClaimCollection(ctx context.Context, g d.Group, now time.Time, cold d.CollectionDefaults, provider d.UsageDefaults) (*d.Submission, bool, error) {
	task, ok := g.TaskType()
	if !ok || task == d.TaskMetadata {
		return nil, false, d.ErrConflict
	}
	const candidate = `SELECT target_id,project_id,generation,retry_round,recovery_ref,next_check_at,coalesce(checkpoint,'{}'),observed_modified_at,coalesce(last_observed_at,next_check_at)
 FROM discovery.targets t WHERE task_type=$1 AND next_check_at<=$2 AND status IN ('active','blocked')
 AND (t.task_type<>'scratch.comments.page.v1' OR t.recovery_ref IS NOT NULL OR NOT EXISTS (
 SELECT 1 FROM discovery.pending_ids p WHERE p.inaccessible_since IS NOT NULL AND p.members @> t.project_id))
 AND (task_type<>'scratch.project.archive.v1' OR item_key='check')
 AND (t.task_type<>'scratch.asset.collect.v2' OR NOT EXISTS (SELECT 1 FROM discovery.targets owner WHERE owner.task_type='scratch.asset.collect.v2' AND owner.checkpoint ? 'Asset' AND owner.checkpoint->>'Asset'=t.checkpoint->>'Asset'
 AND owner.target_id<t.target_id AND owner.status <> 'done' AND owner.next_check_at IS NOT NULL))
 AND NOT EXISTS (SELECT 1 FROM discovery.submissions s WHERE s.applied_at IS NULL AND
 (s.target_id=t.target_id OR (s.task_id IS NULL AND s.spec->>'group'=$3 AND s.spec->>'submitter'='scratch')
 OR (t.task_type='scratch.asset.collect.v2' AND s.spec->'payload'->>'asset_md5ext'=t.checkpoint->>'Asset')))
`
	read := func(row *sql.Row) (collectionTarget, error) {
		var t collectionTarget
		var raw []byte
		err := row.Scan(&t.id, &t.project, &t.generation, &t.retry, &t.recovery, &t.due, &raw, &t.modified, &t.observed)
		if err == nil {
			err = json.Unmarshal(raw, &t.state)
		}
		return t, err
	}
	t, err := read(s.DB.QueryRowContext(ctx, candidate+" ORDER BY next_check_at,target_id LIMIT 1", task, now, g))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	original := t
	// 外部查询和估值不持锁，写入前按原观察、代次和排期重新领取。
	recheck := func() (*sql.Tx, error) {
		tx, err := locked(ctx, s.DB)
		if err != nil {
			return nil, err
		}
		latest, err := read(tx.QueryRowContext(ctx, candidate+" AND t.target_id=$4 FOR UPDATE", task, now, g, original.id))
		if err == nil && reflect.DeepEqual(latest, original) {
			return tx, nil
		}
		tx.Rollback()
		if errors.Is(err, sql.ErrNoRows) {
			err = nil
		}
		return nil, err
	}
	if g == d.GroupArchive && t.modified != nil && t.recovery == nil {
		if s.CurrentArchive == nil {
			return nil, false, fmt.Errorf("archive state reader unavailable")
		}
		current, lookupErr := s.CurrentArchive(ctx, t.project, *t.modified)
		if current != nil || lookupErr != nil {
			tx, err := recheck()
			if err != nil || tx == nil {
				return nil, false, errors.Join(lookupErr, err)
			}
			defer tx.Rollback()
			if lookupErr == nil && (!current.Version.Valid() || current.Complete && len(current.Missing) > 0) {
				lookupErr = d.ErrConflict
			}
			status := d.TargetBlocked
			var next *time.Time
			if lookupErr != nil {
				// 状态核对不消耗执行器的补查轮次。
				due := now.Add(time.Minute)
				next = &due
			} else if current.Complete || len(current.Missing) > 0 {
				// 以本轮核对开始时间排序，元数据采样可能早于上一次归档。
				written, err := saveVersion(ctx, tx, t.project, *current, now, now)
				if err != nil {
					return nil, false, err
				}
				status = d.TargetDone
				if !written {
					status = d.TargetActive
					due := now.Add(time.Minute)
					next = &due
				}
			}
			_, err = tx.ExecContext(ctx, `UPDATE discovery.targets SET status=$2,next_check_at=$3 WHERE target_id=$1`, t.id, status, next)
			if err == nil {
				err = tx.Commit()
			}
			return nil, err == nil, errors.Join(lookupErr, err)
		}
	}
	t.generation++
	spec := d.TaskSpec{
		Submitter:  "scratch",
		Group:      g,
		TaskType:   task,
		WorkKey:    d.WorkKey(fmt.Sprintf("%s:%d:%d", g, t.id, t.generation)),
		EligibleAt: t.due,
	}
	in := d.CollectionInputs{
		SaveOnly: t.recovery != nil,
	}
	unit := d.UnitCompleteVersion
	switch g {
	case d.GroupArchive:
		if t.state.Observation == "" {
			return nil, false, d.ErrConflict
		}
		spec.Payload = d.ArchivePayload{
			ProjectID:   t.project,
			VersionKey:  d.VersionKey("obs:" + t.state.Observation),
			RecoveryRef: t.recovery,
		}
		err = s.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM discovery.targets WHERE project_id=$1 AND task_type=$2 AND item_key<>'check' AND last_success_at IS NOT NULL)`, t.project, task).Scan(&in.Incremental)
		if err != nil {
			return nil, false, err
		}
	case d.GroupComments:
		unit = "root_comment"
		c := t.state.Comments
		if c == nil {
			c = &d.CommentsCheckpoint{
				Stream: d.RootComments,
				PageNo: 1,
			}
		}
		spec.Payload = d.CommentsPayload{
			ProjectID:       t.project,
			Stream:          d.RootComments,
			PageSize:        40,
			Cursor:          c.NextCursor,
			StopAtCommentID: c.StopAtCommentID,
			RecoveryRef:     t.recovery,
		}
		in.Page = c.PageNo
		in.Previous = c.AddedSoFar
		in.Incremental = c.CoveredAt != nil
		if in.Incremental {
			end := now
			if c.StartedAt != nil {
				end = *c.StartedAt
			}
			in.Elapsed = end.Sub(*c.CoveredAt).Hours() / 24
		}
	case d.GroupRepair:
		unit = d.UnitVerifiedAsset
		if a := t.state.Avatar; a != nil {
			if !a.Valid() || a.ProjectID != t.project || t.recovery != nil {
				return nil, false, d.ErrConflict
			}
			spec.Payload = *a
			in.Reason = d.RepairMissing
			in.Round = d.RepairRound(t.retry) + 1
			in.Extension = ".png"
			break
		}
		in.Extension = path.Ext(string(t.state.Asset))
		in.Reason = t.state.Reason
		in.Round = t.state.Round
		if !in.Reason.Valid() || in.Round < 1 || !t.state.Version.Valid() {
			return nil, false, d.ErrConflict
		}
		spec.Payload = d.RepairPayload{
			ProjectID:   t.project,
			VersionKey:  d.VersionKey(t.state.Version),
			AssetMD5Ext: t.state.Asset,
			RecoveryRef: t.recovery,
		}
	}
	if err = collectionHistory(ctx, s.DB, g, t.project, now, &in); err != nil {
		return nil, false, err
	}
	mode := d.ExecutionFetch
	if in.SaveOnly {
		mode = d.ExecutionSave
	}
	defaults, err := provider.Defaults(ctx, task, mode)
	if err != nil {
		return nil, false, err
	}
	if defaults.TaskType != task || defaults.BaseObjects != 1 || defaults.Version == "" {
		return nil, false, d.ErrConflict
	}
	if err = in.Resources(g, now, defaults); err != nil {
		return nil, false, err
	}
	spec.EstimatedUsage = in.Usage.Values
	spec.EstimatedDurationMS = in.Duration.MedianMS
	spec.ExpectedValue = in.Expected(g, cold)
	if err = spec.Validate(); err != nil {
		return nil, false, err
	}
	estimate := d.Estimate{
		Formula: d.RuleVersion(string(g) + ".v1"),
		Unit:    unit,
		Scale:   1000,
		AsOf:    now,
		Inputs:  in,
	}
	wire, err := encodeSpec(spec)
	if err != nil {
		return nil, false, err
	}
	snapshot, err := encodeEstimate(estimate)
	if err != nil {
		return nil, false, err
	}
	tx, err := recheck()
	if err != nil || tx == nil {
		return nil, false, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `UPDATE discovery.targets SET generation=$2 WHERE target_id=$1`, t.id, t.generation)
	if err != nil {
		return nil, false, err
	}
	sub, err := readSubmission(tx.QueryRowContext(ctx, `INSERT INTO discovery.submissions(work_key,target_id,generation,spec,estimate,created_at)
 VALUES($1,$2,$3,$4,$5,$6) RETURNING `+submissionColumns, spec.WorkKey, t.id, t.generation, string(wire), string(snapshot), now))
	if err != nil {
		return nil, false, err
	}
	return &sub, false, tx.Commit()
}

type collectionFacts struct {
	Result  *d.CollectionResult // 原始结果及保存凭证
	Success *bool               // 有明确执行结论时参与统计
	From    *time.Time          // 完整增量时段的上次覆盖时间
	To      *time.Time          // 本轮首页采样时间
	Added   d.Count             // 整轮新增主评论
}

func collectionHistory(ctx context.Context, db *sql.DB, g d.Group, id d.ProjectID, now time.Time, in *d.CollectionInputs) error {
	start := now.Add(-30 * 24 * time.Hour)
	rows, err := db.QueryContext(ctx, `SELECT s.estimate->'inputs',i.facts->'collection',i.result_at,t.project_id,s.task_id,i.processed_at,s.actual_usage,s.actual_duration_ms,i.task_status
 FROM discovery.inbox i JOIN discovery.submissions s USING(task_id) JOIN discovery.targets t USING(target_id)
 WHERE s.spec->>'group'=$1 AND i.result_at>=$2 AND i.result_at<$3 AND i.processed_at<=$3 AND i.facts ? 'collection'
 AND NOT EXISTS(SELECT 1 FROM discovery.inbox other WHERE other.task_id=i.task_id AND other.conflicting)
 AND s.outcome<>'superseded'`, g, start, now)
	if err != nil {
		return err
	}
	defer rows.Close()
	var pages, success, added d.Count
	for rows.Next() {
		var a, b []byte
		var at time.Time
		var project d.ProjectID
		var sample d.UsageSample
		var usage []byte
		var status d.TerminalStatus
		if err = rows.Scan(&a, &b, &at, &project, &sample.TaskID, &sample.AppliedAt, &usage, &sample.DurationMS, &status); err != nil {
			return err
		}
		var old d.CollectionInputs
		var f collectionFacts
		if err = json.Unmarshal(a, &old); err != nil {
			return err
		}
		if err = json.Unmarshal(b, &f); err != nil {
			return err
		}
		if g == d.GroupComments && project == id && f.From != nil && f.To != nil && !f.From.Before(start) && f.To.Before(now) {
			in.Days += f.To.Sub(*f.From).Hours() / 24
			in.Growth += f.Added
		}
		sameUsage := old.Incremental == in.Incremental
		sameDuration := sameUsage
		switch g {
		case d.GroupComments:
			sameUsage = sameUsage && old.Page == in.Page
		case d.GroupRepair:
			sameUsage = old.Reason == in.Reason && old.Round == in.Round
			sameDuration = old.Extension == in.Extension

		}
		if old.SaveOnly == in.SaveOnly && (sameDuration || sameUsage) {
			sample.Objects = 1
			sample.OccurredAt = at
			sample.Mode = d.ExecutionFetch
			if old.SaveOnly {
				sample.Mode = d.ExecutionSave
			}
			sample.Succeeded = sameDuration && status == d.TaskSucceeded && f.Success != nil && *f.Success
			if sameUsage && len(usage) > 0 {
				var u usageJSON
				if err = json.Unmarshal(usage, &u); err != nil {
					return err
				}
				sample.Usage = u.domain()
			}
			in.Samples = append(in.Samples, sample)
		}
		if f.Success == nil || old.SaveOnly {
			continue
		}
		same := old.Incremental == in.Incremental
		switch g {
		case d.GroupRepair:
			if old.Reason != in.Reason {
				continue
			}
			same = old.Round == in.Round
		case d.GroupComments:
			if !same || at.Before(now.Add(-7*24*time.Hour)) {
				continue
			}
			pages++
			if *f.Success {
				success++
				added += f.Result.Comments.Added
			}
			same = old.Page == in.Page
		}
		in.Total++
		if *f.Success {
			in.Saved++
		}
		if same {
			in.Confirmed++
			if *f.Success {
				in.Success++
				if g == d.GroupComments {
					in.Added += f.Result.Comments.Added
				}
			}
		}
	}
	if in.Confirmed == 0 && g == d.GroupComments {
		in.Confirmed = pages
		in.Success = success
		in.Added = added
	}
	return rows.Err()
}
