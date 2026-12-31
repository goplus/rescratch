package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"reflect"
	"sync"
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
	incremental *bool           // 组批预读的历史归档标记
	modified    *time.Time      // 上游修改时间
	observed    time.Time       // 本次观察时间
	id          d.TargetID      // 待领取目标
	project     d.ProjectID     // 所属作品
	generation  d.Generation    // 当前代次
	retry       d.RetryRound    // 已安排的补查轮次
	recovery    *d.RecoveryRef  // 仅补存时的结果引用
	due         time.Time       // 最早允许执行时间
	state       collectionState // 当前进度
}

// 分开判断目标占用、组内待确认原单和文件去重，避免逐个候选遍历全部未应用提交。
func collectionCandidate(g d.Group) string {
	const base = `SELECT target_id,project_id,generation,retry_round,recovery_ref,next_check_at,coalesce(checkpoint,'{}'),observed_modified_at,coalesce(last_observed_at,next_check_at)
 FROM discovery.targets t WHERE task_type=$1 AND next_check_at<=$2 AND status IN ('active','blocked')
 AND NOT EXISTS (SELECT 1 FROM discovery.submissions s WHERE s.applied_at IS NULL AND s.target_id=t.target_id)
 AND NOT EXISTS (SELECT 1 FROM discovery.submissions s WHERE s.applied_at IS NULL AND s.task_id IS NULL AND s.dispatch_key IS NULL AND s.batch_key IS NULL
 AND s.spec->>'group'=$3 AND s.spec->>'submitter'='scratch')`
	switch g {
	case d.GroupArchive:
		return base + " AND item_key='check'"
	case d.GroupComments:
		return base + ` AND (t.recovery_ref IS NOT NULL OR NOT EXISTS (
 SELECT 1 FROM discovery.pending_ids p WHERE p.inaccessible_since IS NOT NULL AND p.members @> t.project_id))`
	case d.GroupRepair:
		return base + ` AND NOT EXISTS (SELECT 1 FROM discovery.targets owner WHERE owner.task_type='scratch.asset.collect.v2' AND owner.checkpoint ? 'Asset' AND owner.checkpoint->>'Asset'=t.checkpoint->>'Asset'
 AND owner.target_id<t.target_id AND owner.status <> 'done' AND owner.next_check_at IS NOT NULL)
 AND NOT EXISTS (SELECT 1 FROM discovery.submissions s WHERE s.applied_at IS NULL
 AND s.spec->'payload'->>'asset_md5ext'=t.checkpoint->>'Asset')`
	}
	return base + " AND false"
}

func readTarget(row rowScanner) (collectionTarget, error) {
	var t collectionTarget
	var raw []byte
	err := row.Scan(&t.id, &t.project, &t.generation, &t.retry, &t.recovery, &t.due, &raw, &t.modified, &t.observed)
	if err == nil {
		err = json.Unmarshal(raw, &t.state)
	}
	return t, err
}

// 每组单独缓存。只预取快照，领取时仍按原条件加锁复核。
type targetBatch struct {
	sync.Mutex
	pending []collectionTarget
}

func (s *Store) nextTarget(ctx context.Context, task d.TaskType, now time.Time, g d.Group) (collectionTarget, error) {
	ordered := collectionCandidate(g) + " ORDER BY next_check_at,target_id"
	batch := s.batches[g]
	if batch == nil {
		return readTarget(s.DB.QueryRowContext(ctx, ordered+" LIMIT 1", task, now, g))
	}
	batch.Lock()
	defer batch.Unlock()
	if len(batch.pending) == 0 {
		rows, err := s.DB.QueryContext(ctx, ordered+" LIMIT 64", task, now, g)
		if err != nil {
			return collectionTarget{}, err
		}
		defer rows.Close()
		var targets []collectionTarget
		for rows.Next() {
			t, err := readTarget(rows)
			if err != nil {
				return collectionTarget{}, err
			}
			targets = append(targets, t)
		}
		if err := rows.Err(); err != nil {
			return collectionTarget{}, err
		}
		if len(targets) == 0 {
			return collectionTarget{}, sql.ErrNoRows
		}
		batch.pending = targets
	}
	t := batch.pending[0]
	batch.pending = batch.pending[1:]
	return t, nil
}

// EnablePrefetch 在启动提交循环前调用。素材修复需要逐次核对跨作品的文件归属。
func (s *Store) EnablePrefetch() {
	s.batches = map[d.Group]*targetBatch{d.GroupArchive: {}, d.GroupComments: {}}
}

var errPrefetchChanged = errors.New("prefetched target changed")

func (s *Store) ClaimCollection(ctx context.Context, g d.Group, now time.Time, cold d.CollectionDefaults, provider d.UsageDefaults) (*d.Submission, bool, error) {
	for {
		sub, local, err := s.claimCandidate(ctx, g, now, cold, provider)
		batch := s.batches[g]
		if !errors.Is(err, errPrefetchChanged) || batch == nil {
			return sub, local, err
		}
		batch.Lock()
		more := len(batch.pending) > 0
		batch.Unlock()
		if !more {
			return nil, false, nil
		}
	}
}

func (s *Store) claimCandidate(ctx context.Context, g d.Group, now time.Time, cold d.CollectionDefaults, provider d.UsageDefaults) (*d.Submission, bool, error) {
	task, ok := g.TaskType()
	if !ok || task == d.TaskMetadata {
		return nil, false, d.ErrConflict
	}
	candidateStart := time.Now()
	t, err := s.nextTarget(ctx, task, now, g)
	if timing, ok := s.Timing.(d.TimingRecorder); ok {
		var failure error
		if !errors.Is(err, sql.ErrNoRows) {
			failure = err
		}
		timing.RecordStage(d.StageTiming{Started: candidateStart, Group: g, Stage: d.StageCandidate, Duration: time.Since(candidateStart), Err: failure})
	}
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return s.claimTarget(ctx, g, now, cold, provider, t)
}
func (s *Store) claimTarget(ctx context.Context, g d.Group, now time.Time, cold d.CollectionDefaults, provider d.UsageDefaults, t collectionTarget) (*d.Submission, bool, error) {
	task, _ := g.TaskType()
	original := t
	// 外部查询和估值不持锁，写入前按原观察、代次和排期重新领取。
	var recordLock func()
	defer func() {
		if recordLock != nil {
			recordLock()
		}
	}()
	recheck := func() (*sql.Tx, error) {
		tx, record, err := s.beginLocked(ctx)
		if err != nil {
			return nil, err
		}
		recordLock = record
		if err = s.checkBatch(ctx, tx, g); err != nil {
			tx.Rollback()
			return nil, err
		}
		latest, err := readTarget(tx.QueryRowContext(ctx, collectionCandidate(g)+" AND t.target_id=$4 FOR UPDATE", task, now, g, original.id))
		if err == nil && reflect.DeepEqual(latest, original) {
			return tx, nil
		}
		tx.Rollback()
		if err == nil || errors.Is(err, sql.ErrNoRows) {
			if s.batches[g] != nil {
				return nil, errPrefetchChanged
			}
			return nil, nil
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
			if err == errPrefetchChanged {
				return nil, false, err
			}
			if err != nil || tx == nil {
				return nil, false, errors.Join(lookupErr, err)
			}
			defer tx.Rollback()
			if lookupErr == nil && (!current.Version.Valid() || current.OnDemand && !current.SourceReady() || current.Complete && len(current.Missing) > 0) {
				lookupErr = d.ErrConflict
			}
			status := d.TargetBlocked
			var next *time.Time
			if lookupErr != nil {
				// 状态核对不消耗执行器的补查轮次。
				due := now.Add(time.Minute)
				next = &due
			} else if current.SourceReady() || len(current.Missing) > 0 {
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
	submission, err := s.prepareCollection(ctx, g, t, now, cold, provider, s.batch)
	if err != nil {
		return nil, false, err
	}
	spec, estimate := submission.Spec, submission.Estimate
	now = estimate.AsOf
	t.generation++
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
	var key any
	if s.batch != nil {
		key = s.batch.Key
	}
	sub, err := readSubmission(tx.QueryRowContext(ctx, `INSERT INTO discovery.submissions(work_key,target_id,generation,spec,estimate,created_at,batch_key)
 VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING `+submissionColumns, spec.WorkKey, t.id, t.generation, string(wire), string(snapshot), now, key))
	if err != nil {
		return nil, false, err
	}
	if s.batch != nil {
		if _, err = tx.ExecContext(ctx, `UPDATE discovery.dispatch_batches SET member_count=member_count+1 WHERE work_key=$1`, key); err != nil {
			return nil, false, err
		}
	}
	return &sub, false, tx.Commit()
}

type collectionFacts struct {
	Result    *d.CollectionResult // 原始结果及保存凭证
	Success   *bool               // 有明确执行结论时参与统计
	From      *time.Time          // 完整增量时段的上次覆盖时间
	To        *time.Time          // 本轮首页采样时间
	Added     d.Count             // 整轮新增主评论
	PageAdded d.Count             // 当前页新增主评论
}

func (s *Store) collectionInput(ctx context.Context, g d.Group, id d.ProjectID, now time.Time, in *d.CollectionInputs) (time.Time, error) {
	if s.Estimates.snapshot(ctx, now, func(x *index) { now = x.asOf; x.collection(g, id, in) }) {
		return now, nil
	}
	return now, collectionHistory(ctx, s.DB, g, id, now, in)
}

func collectionHistory(ctx context.Context, db *sql.DB, g d.Group, id d.ProjectID, now time.Time, in *d.CollectionInputs) error {
	start := now.Add(-30 * 24 * time.Hour)
	rows, err := db.QueryContext(ctx, `SELECT f.task_id,f.project_id,f.incremental,f.save_only,f.extension,f.reason,f.round,f.page,
	 f.added,f.page_added,f.from_at,f.to_at,f.succeeded,f.occurred_at,f.applied_at,
 u.download_bytes,u.upload_bytes,u.worker_ms,u.duration_ms
	FROM discovery.collection_facts f
	JOIN discovery.submissions s USING(task_id)
	LEFT JOIN discovery.usage_samples u USING(task_id)
	WHERE f.group_name=$1 AND f.occurred_at>=$2 AND f.occurred_at<$3 AND f.applied_at<=$3 AND NOT f.conflicted
	AND (s.outcome IS NULL OR s.outcome <> 'superseded')
	AND NOT EXISTS (SELECT 1 FROM discovery.inbox conflict WHERE conflict.task_id=f.task_id AND conflict.conflicting)
 ORDER BY f.occurred_at,f.task_id`, g, start, now)
	if err != nil {
		return err
	}
	defer rows.Close()
	var pages, success, added d.Count
	for rows.Next() {
		var taskID d.TaskID
		var at, applied time.Time
		var project d.ProjectID
		var sample d.UsageSample
		var incremental bool
		var saveOnly bool
		var extension sql.NullString
		var reason sql.NullString
		var round, page, factAdded, pageAdded d.Count
		var from, to *time.Time
		var factSuccess *bool
		var download, upload, worker *int64
		var duration *int64
		if err = rows.Scan(&taskID, &project, &incremental, &saveOnly, &extension, &reason, &round, &page, &factAdded, &pageAdded, &from, &to, &factSuccess, &at, &applied,
			&download, &upload, &worker, &duration); err != nil {
			return err
		}
		old := d.CollectionInputs{Incremental: incremental, Reason: d.RepairReason(reason.String), Round: d.RepairRound(round), Page: page}
		old.SaveOnly = saveOnly
		old.Extension = extension.String
		if from != nil && to != nil && g == d.GroupComments && project == id && !from.Before(start) && to.Before(now) {
			in.Days += to.Sub(*from).Hours() / 24
			in.Growth += factAdded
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
			sample.AppliedAt = applied
			sample.TaskID = taskID
			sample.Mode = d.ExecutionFetch
			if old.SaveOnly {
				sample.Mode = d.ExecutionSave
			}
			sample.Succeeded = sameDuration && factSuccess != nil && *factSuccess
			if sameUsage {
				if download != nil {
					v := d.ByteCount(*download)
					sample.Usage.DownloadBytes = &v
				}
				if upload != nil {
					v := d.ByteCount(*upload)
					sample.Usage.UploadBytes = &v
				}
				if worker != nil {
					v := d.Milliseconds(*worker)
					sample.Usage.WorkerMS = &v
				}
			}
			if sameDuration && duration != nil {
				v := d.Milliseconds(*duration)
				sample.DurationMS = &v
			}
			in.Samples = append(in.Samples, sample)
		}
		if factSuccess == nil || old.SaveOnly {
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
			if *factSuccess {
				success++
				added += pageAdded
			}
			same = old.Page == in.Page
		}
		in.Total++
		if *factSuccess {
			in.Saved++
		}
		if same {
			in.Confirmed++
			if *factSuccess {
				in.Success++
				if g == d.GroupComments {
					in.Added += pageAdded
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

func (s *Store) prepareCollection(ctx context.Context, g d.Group, t collectionTarget, now time.Time, cold d.CollectionDefaults, provider d.UsageDefaults, batch *d.DispatchBatch) (*d.Submission, error) {
	task, _ := g.TaskType()
	var err error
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
			return nil, d.ErrConflict
		}
		spec.Payload = d.ArchivePayload{
			ProjectID:   t.project,
			VersionKey:  d.VersionKey("obs:" + t.state.Observation),
			RecoveryRef: t.recovery,
		}
		if t.incremental != nil {
			in.Incremental = *t.incremental
		} else {
			err = s.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM discovery.targets WHERE project_id=$1 AND task_type=$2 AND item_key<>'check' AND last_success_at IS NOT NULL)`, t.project, task).Scan(&in.Incremental)
			if err != nil {
				return nil, err
			}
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
	case d.GroupRepair:
		unit = d.UnitVerifiedAsset
		if a := t.state.Avatar; a != nil {
			if !a.Valid() || a.ProjectID != t.project || t.recovery != nil {
				return nil, d.ErrConflict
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
			return nil, d.ErrConflict
		}
		spec.Payload = d.RepairPayload{
			ProjectID:   t.project,
			VersionKey:  d.VersionKey(t.state.Version),
			AssetMD5Ext: t.state.Asset,
			RecoveryRef: t.recovery,
		}
	}
	started := time.Now()
	now, err = s.collectionInput(ctx, g, t.project, now, &in)
	if timing, ok := s.Timing.(d.TimingRecorder); ok {
		timing.RecordStage(d.StageTiming{Started: started, Group: g, Stage: d.StageEstimate, Duration: time.Since(started), Err: err})
	}
	if err != nil {
		return nil, err
	}
	if g == d.GroupComments && in.Incremental {
		c := t.state.Comments
		end := now
		if c.StartedAt != nil {
			end = *c.StartedAt
		}
		in.Elapsed = end.Sub(*c.CoveredAt).Hours() / 24
	}
	mode := d.ExecutionFetch
	if in.SaveOnly {
		mode = d.ExecutionSave
	}
	defaults, err := provider.Defaults(ctx, task, mode)
	if err != nil {
		return nil, err
	}
	if defaults.TaskType != task || defaults.BaseObjects != 1 || defaults.Version == "" {
		return nil, d.ErrConflict
	}
	if err = in.Resources(g, now, defaults); err != nil {
		return nil, err
	}
	spec.EstimatedUsage = in.Usage.Values
	spec.EstimatedDurationMS = in.Duration.MedianMS
	spec.ExpectedValue = in.Expected(g, cold)
	if err = spec.Validate(); err != nil {
		return nil, err
	}
	estimate := d.Estimate{
		Formula: d.RuleVersion(string(g) + ".v1"),
		Unit:    unit,
		Scale:   1000,
		AsOf:    now,
		Inputs:  in,
	}
	if batch != nil && !batch.CanAppend(spec, estimate) {
		return nil, d.ErrStaleCandidate
	}

	return &d.Submission{WorkKey: spec.WorkKey, Spec: spec, Estimate: estimate, CreatedAt: now, Target: &d.TargetGeneration{TargetID: t.id, Generation: t.generation}}, nil
}
