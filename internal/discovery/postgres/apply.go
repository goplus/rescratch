package postgres

import (
	"cmp"
	"context"

	"encoding/json"
	"fmt"
	"math/big"
	"math/rand/v2"
	"reflect"
	"slices"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func compareProjectID(a, b d.MetadataResult) int { return cmp.Compare(a.ProjectID, b.ProjectID) }

func sameInstant(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

func sameResult(a, b d.MetadataResult) bool {
	if !sameInstant(a.ObservedAt, b.ObservedAt) || !sameInstant(a.RetryAt, b.RetryAt) {
		return false
	}
	if !sameInstant(a.SharedAt, b.SharedAt) || !sameInstant(a.ModifiedAt, b.ModifiedAt) {
		return false
	}
	a.SharedAt, b.SharedAt = nil, nil
	a.ModifiedAt, b.ModifiedAt = nil, nil
	if a.Snapshot != nil && b.Snapshot != nil {
		x, y := *a.Snapshot, *b.Snapshot
		if !x.ObservedAt.Equal(y.ObservedAt) {
			return false
		}
		x.ObservedAt, y.ObservedAt = time.Time{}, time.Time{}
		a.Snapshot, b.Snapshot = &x, &y
	}
	a.ObservedAt = nil
	b.ObservedAt = nil
	a.RetryAt = nil
	b.RetryAt = nil
	return reflect.DeepEqual(a, b)
}

func payloadIDs(p d.MetadataPayload) []d.ProjectID {
	if p.Range == nil {
		return slices.Clone(p.ProjectIDs)
	}
	ids := make([]d.ProjectID, 0, p.Range.High-p.Range.Low+1)
	for id := p.Range.Low; id <= p.Range.High; id++ {
		ids = append(ids, id)
	}
	return ids
}

func isPermanentError(code *d.ErrorCode) bool {
	if code == nil {
		return false
	}
	switch string(*code) {
	case "INVALID_ARGUMENT", "PERMISSION_DENIED", "UNAUTHENTICATED":
		return true
	default:
		return false
	}
}

func (s *Store) Apply(ctx context.Context, event d.InboxEvent, items []d.MetadataResult, track []d.TaskType, now time.Time) error {
	if err := validateEvent(event); err != nil {
		return err
	}
	for _, item := range items {
		if item.Snapshot != nil && (item.Outcome == d.OutcomeSaved || item.Outcome == d.OutcomeUnchanged) {
			return s.apply(ctx, event, items, track, now, nil)
		}
	}
	return s.apply(ctx, event, items, track, now, &heatPlan{})
}
func (s *Store) apply(ctx context.Context, event d.InboxEvent, items []d.MetadataResult, track []d.TaskType, now time.Time, plan *heatPlan) error {
	tx, recordLock, err := s.beginLocked(ctx)
	if err != nil {
		return err
	}
	defer recordLock()
	defer tx.Rollback()
	sub, err := readSubmission(tx.QueryRowContext(ctx, `SELECT `+submissionColumns+` FROM discovery.submissions WHERE task_id=$1 FOR UPDATE`, event.TaskID))
	if err != nil {
		return err
	}
	var conflict bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM discovery.inbox WHERE task_id=$1 AND conflicting)`, event.TaskID).Scan(&conflict); err != nil {
		return err
	}
	if conflict {
		return d.ErrConflict
	}
	stored, _, err := readEvent(tx.QueryRowContext(ctx, `SELECT `+eventColumns+` FROM discovery.inbox WHERE event_id=$1 FOR UPDATE`, event.ID))
	if err != nil {
		return err
	}
	if !sameEvent(stored, event) {
		return d.ErrConflict
	}
	if stored.ProcessedAt != nil {
		return tx.Commit()
	}
	if sub.Outcome != nil && *sub.Outcome == d.OutcomeSuperseded {
		if _, err = tx.ExecContext(ctx, `UPDATE discovery.inbox SET processed_at=$2 WHERE event_id=$1`, event.ID, now); err != nil {
			return err
		}
		return tx.Commit()
	}
	if sub.AppliedAt != nil {
		prior, priorItems, err := readEvent(tx.QueryRowContext(ctx, `SELECT `+eventColumns+` FROM discovery.inbox WHERE task_id=$1 AND processed_at IS NOT NULL AND facts ? 'items' ORDER BY received_at,event_id LIMIT 1`, event.TaskID))
		if err != nil {
			return err
		}
		slices.SortFunc(items, compareProjectID)
		if !sameEvent(prior, event) || !slices.EqualFunc(priorItems, items, sameResult) {
			return d.ErrConflict
		}
		_, err = tx.ExecContext(ctx, `UPDATE discovery.inbox SET processed_at=$2 WHERE event_id=$1`, event.ID, now)
		if err != nil {
			return err
		}
		return tx.Commit()
	}
	p := sub.Spec.Payload.(d.MetadataPayload)
	if p.Range != nil && p.Range.High-p.Range.Low >= d.MaxBatchSize {
		return fmt.Errorf("batch exceeds result limit")
	}
	if err = d.ValidateResults(payloadIDs(p), items); err != nil {
		return err
	}
	slices.SortFunc(items, compareProjectID)
	var evidence []d.MetadataResult
	var lastObserved *time.Time
	if sub.Target != nil {
		var gen d.Generation
		if err = tx.QueryRowContext(ctx, `SELECT generation,last_observed_at FROM discovery.targets WHERE target_id=$1 FOR UPDATE`, sub.Target.TargetID).Scan(&gen, &lastObserved); err != nil {
			return err
		}
		if gen != sub.Target.Generation {
			return d.ErrStaleCandidate
		}
	}
	if p.RecoveryRef != nil {
		var failureKey d.WorkKey
		if sub.Target != nil {
			err = tx.QueryRowContext(ctx, `SELECT s.work_key FROM discovery.submissions s JOIN discovery.inbox i USING(task_id)
 WHERE s.target_id=$1 AND s.generation<$2 AND i.processed_at IS NOT NULL AND i.facts ? 'items'
 AND EXISTS(SELECT FROM jsonb_array_elements(i.facts->'recovery_items') r WHERE r->>'RecoveryRef'=$3 AND (r->>'ProjectID')::bigint=$4)
 ORDER BY s.generation DESC LIMIT 1`, sub.Target.TargetID, sub.Target.Generation, *p.RecoveryRef, items[0].ProjectID).Scan(&failureKey)
		} else {
			err = tx.QueryRowContext(ctx, `SELECT last_failure_key FROM discovery.pending_ids WHERE claimed_by=$1`, sub.WorkKey).Scan(&failureKey)
		}
		if err != nil {
			return err
		}
		var raw []byte
		err = tx.QueryRowContext(ctx, `SELECT i.facts FROM discovery.inbox i JOIN discovery.submissions s USING(task_id) WHERE s.work_key=$1 AND i.processed_at IS NOT NULL AND i.facts ? 'items' ORDER BY i.received_at,i.event_id LIMIT 1`, failureKey).Scan(&raw)
		if err != nil {
			return err
		}
		var previous factsJSON
		if err = json.Unmarshal(raw, &previous); err != nil {
			return err
		}
		evidence = previous.RecoveryItems
		for _, item := range items {
			if item.Outcome == d.OutcomeUnknown {
				continue
			}
			if item.Outcome != d.OutcomeSaved && item.Outcome != d.OutcomeUnchanged && item.Outcome != d.OutcomeSaveFailed {
				return d.ErrConflict
			}
			matched := false
			for _, prior := range evidence {
				if prior.ProjectID == item.ProjectID && reflect.DeepEqual(prior.ObservationRef, item.ObservationRef) && prior.ObservedAt != nil && item.ObservedAt != nil && prior.ObservedAt.Equal(*item.ObservedAt) {
					matched = true
					break
				}
			}
			if !matched {
				return fmt.Errorf("save-only result changed observation")
			}
		}
	}
	// 首次校验通过后释放事务锁，外部读取结束再重新核对代次和幂等状态。
	if plan == nil {
		if err := tx.Rollback(); err != nil {
			return err
		}
		recordLock()
		prepared, err := s.planHeat(ctx, items, slices.Contains(track, d.TaskMetadata))
		if err != nil {
			return err
		}
		return s.apply(ctx, event, items, track, now, &prepared)
	}
	resultItems := slices.Clone(items)
	in := sub.Estimate.Inputs.(d.ScanEstimateInputs)
	if sub.Spec.Group != d.GroupDiscovery && (in.Follow == nil || in.Follow.Group != sub.Spec.Group) {
		return d.ErrConflict
	}
	origin := in.OriginKey
	if origin == "" {
		origin = sub.WorkKey
	}
	history := map[d.ProjectID]*pendingHistory{}
	if p.Range == nil && sub.Target == nil {
		history, err = takePending(ctx, tx, sub.WorkKey, p.ProjectIDs)
		if err != nil {
			return err
		}
	}
	base := pendingHistory{origin: origin}
	follow := followCounts{}
	counts := d.MetadataFacts{}
	type pendingKey struct {
		history  *pendingHistory // 保留每个来源集合的复扫轮次及时间
		reason   d.PendingReason // 同一待办集合的失败原因
		observed time.Time       // 本次不可访问的观察时间
		retry    d.RetryRound    // 共享的补查轮次
		next     time.Time       // 下次可领取时间，零值表示停止自动排期
	}
	sets := map[pendingKey][]d.ProjectID{}
	retry := in.RetryRound
	retry, next, err := s.retryTime(retry, event.Facts.OccurredAt)
	if err != nil {
		return err
	}
	written, err := plan.writeTargets(ctx, tx, items, track, now, p.Range == nil, sub.Target != nil)
	if err != nil {
		return err
	}
	for idx, item := range items {
		switch item.Outcome {
		case d.OutcomeSaved, d.OutcomeUnchanged:
			counts.Accessible++
			counts.Saved++
			if item.IndexedNew != nil && *item.IndexedNew {
				counts.IndexedNew++
			}
			if item.Changed != nil {
				counts.Comparable++
				if *item.Changed {
					counts.Changed++
				}
			}
		case d.OutcomeSaveFailed:
			counts.Accessible++
			counts.SaveFailed++
		case d.OutcomeInaccessible:
			counts.Inaccessible++
		case d.OutcomeUnknown:
			counts.Unknown++
		}
		if item.Outcome == d.OutcomeInaccessible && lastObserved != nil && !item.ObservedAt.After(*lastObserved) {
			continue
		}
		h := history[item.ProjectID]
		if h == nil {
			h = &base
		}
		if sub.Spec.Group == d.GroupRescan && !in.Follow.Recovered && item.Outcome != d.OutcomeUnknown {
			if h.last != nil && (item.ObservedAt == nil || !item.ObservedAt.After(*h.last)) {
				return d.ErrConflict
			}
			follow.Total++
			if item.Outcome != d.OutcomeInaccessible {
				follow.Positive++
			}
		}
		if sub.Target != nil && (item.Outcome == d.OutcomeSaved || item.Outcome == d.OutcomeUnchanged || item.Outcome == d.OutcomeSaveFailed) {
			if !written[item.ProjectID] {
				continue
			}
			if item.Outcome != d.OutcomeSaveFailed && item.Changed != nil && plan.prior[item.ProjectID].updated != nil {
				follow.Total++
				if *item.Changed {
					follow.Positive++
				}
			}
		}
		// 超时仍可用原引用补存。执行器明确报告采样已失效时，下轮只重取这一项。
		expired := item.ErrorCode != nil && *item.ErrorCode == "RECOVERY_UNAVAILABLE"
		if item.Outcome == d.OutcomeUnknown && p.RecoveryRef != nil && !expired {
			for _, prior := range evidence {
				if prior.ProjectID != item.ProjectID {
					continue
				}
				item.ObservedAt = prior.ObservedAt
				item.ObservationRef = prior.ObservationRef
				item.RecoveryRef = prior.RecoveryRef
				break
			}
			items[idx] = item
		}
		if sub.Target != nil && (item.Outcome == d.OutcomeUnknown || item.Outcome == d.OutcomeSaveFailed) {
			if err = recordRefreshFailure(ctx, tx, sub, item, retry, next); err != nil {
				return err
			}
			continue
		}
		var reason d.PendingReason
		switch item.Outcome {
		case d.OutcomeInaccessible:
			reason = d.PendingInaccessible
		case d.OutcomeUnknown:
			reason = d.PendingUnknown
			if p.RecoveryRef != nil && !expired {
				reason = d.PendingSaveFailed
			}
		case d.OutcomeSaveFailed:
			reason = d.PendingSaveFailed
		default:
			continue
		}
		key := pendingKey{
			history: h,
			reason:  reason,
			retry:   retry,
		}
		if reason == d.PendingInaccessible {
			key.observed = *item.ObservedAt
			key.retry = 0
			round := h.round
			if h.last != nil {
				round++
			}
			key.next = item.ObservedAt.Add(d.RescanDelay(round))
		} else if next != nil && !isPermanentError(item.ErrorCode) {
			key.next = *next
			if item.RetryAt != nil && item.RetryAt.After(key.next) {
				key.next = *item.RetryAt
			}
		}
		sets[key] = append(sets[key], item.ProjectID)
	}
	if event.Facts.Metadata != nil && !reflect.DeepEqual(*event.Facts.Metadata, counts) {
		return fmt.Errorf("event summary disagrees with item results")
	}
	for key, ids := range sets {
		var due *time.Time
		if !key.next.IsZero() {
			due = &key.next
		}
		first, recent, rescanRound := key.history.since, key.history.last, key.history.round
		if key.reason == d.PendingInaccessible {
			if recent != nil {
				rescanRound++
			}
			if first == nil {
				first = &key.observed
			}
			recent = &key.observed
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO discovery.pending_ids(origin_key,reason,members,inaccessible_since,last_inaccessible_at,rescan_round,retry_round,next_check_at,last_failure_key) VALUES($1,$2,$3::int8multirange,$4,$5,$6,$7,$8,$9)`, key.history.origin, key.reason, members(ids), first, recent, rescanRound, key.retry, due, sub.WorkKey)
		if err != nil {
			return err
		}
	}
	var usage any
	if event.Facts.ActualUsage != nil {
		raw, err := json.Marshal(usageOut(*event.Facts.ActualUsage))
		if err != nil {
			return err
		}
		usage = string(raw)
	}
	_, err = tx.ExecContext(ctx, `UPDATE discovery.submissions SET actual_usage=$2,actual_duration_ms=$3,applied_at=$4,outcome=CASE WHEN target_id IS NOT NULL THEN $5::text END WHERE work_key=$1`, sub.WorkKey, usage, event.Facts.ActualDurationMS, now, items[0].Outcome)
	if err != nil {
		return err
	}
	facts := factsOut(event.Facts)
	facts.Items = resultItems
	facts.Heat = plan.decisions
	if sub.Spec.Group != d.GroupDiscovery {
		facts.Follow = &follow
	}
	for _, item := range items {
		if item.Outcome == d.OutcomeSaveFailed || item.Outcome == d.OutcomeUnknown && item.RecoveryRef != nil {
			facts.RecoveryItems = append(facts.RecoveryItems, item)
		}
	}
	raw, err := json.Marshal(facts)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE discovery.inbox SET facts=$2,processed_at=$3,
 result_at=$4,has_confirmed=$5,all_resolved=$6 WHERE event_id=$1`, event.ID, string(raw), now,
		event.Facts.OccurredAt, counts.Accessible+counts.Inaccessible > 0, counts.Unknown == 0 && counts.SaveFailed == 0)
	if err != nil {
		return err
	}
	if err = recordUsageSample(ctx, tx, sub, event, now, event.TaskStatus == d.TaskSucceeded && counts.Unknown == 0 && counts.SaveFailed == 0); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) EstimateInput(ctx context.Context, c d.Candidate, asOf time.Time) (d.ScanInput, error) {
	out := d.ScanInput{
		Objects: c.Objects(),
		AsOf:    asOf,
		Mode:    c.Mode(),
	}
	if s.Estimates != nil {
		var ready bool
		if c.Group() == d.GroupDiscovery && c.Bounds == nil {
			if err := s.DB.QueryRowContext(ctx, `SELECT range_id FROM discovery.submissions WHERE work_key=$1`, c.OriginKey).Scan(&c.RangeID); err != nil {
				return out, err
			}
		}
		if c.Group() == d.GroupRescan && c.RetryRound > 0 {
			// 保留前一轮恢复标记的按键读取。
			f, err := s.followBase(ctx, c)
			if err != nil {
				return out, err
			}
			out.Follow = f
		}
		s.Estimates.snapshot(ctx, asOf, func(x *index) {
			g := c.Group()
			if g == d.GroupDiscovery {
				if x.asOf.Before(x.batchTime) {
					return
				}
				var high int64
				if c.Bounds != nil {
					high = int64(c.Bounds.High)
				}
				if r := x.ranges[c.RangeID]; r != nil {
					r.fill(r.starts, high, &out)
				}
			} else {
				f := out.Follow
				if f == nil {
					f = &d.FollowHistory{Group: g, Band: c.Band, Previous: c.Previous}
					out.Follow = f
				}
				if g != d.GroupRefresh || f.Previous != nil {
					b := bucket{group: g, band: c.Band}
					if g == d.GroupRefresh {
						b.project = c.IDs[0]
					}
					local, all := outcomeKeys(b)
					a, z := x.outcomes[local], x.outcomes[all]
					f.Positive, f.Total, f.AllPositive, f.AllTotal = a.yes, a.total, z.yes, z.total
				}
			}
			out.AsOf = x.asOf
			out.History = x.history(bucket{group: g, save: out.Mode == d.ExecutionSave, band: c.Band}, out.Objects)
			ready = true
		})
		if ready {
			return out, nil
		}
	}
	if c.Group() != d.GroupDiscovery {
		f, err := s.followHistory(ctx, c, asOf)
		if err != nil {
			return out, err
		}
		out.Follow = f
	} else {
		rangeID := c.RangeID
		high := d.ProjectID(0)
		if c.Bounds != nil {
			high = c.Bounds.High
		} else {
			if err := s.DB.QueryRowContext(ctx, `SELECT range_id FROM discovery.submissions WHERE work_key=$1`, c.OriginKey).Scan(&rangeID); err != nil {
				return out, err
			}
		}
		rows, err := s.DB.QueryContext(ctx, `SELECT s.work_key FROM discovery.submissions s
 WHERE s.range_id=$1 AND (s.spec->'payload'->>'start_id')::bigint>$2
 AND EXISTS(SELECT 1 FROM discovery.submissions child JOIN discovery.inbox i USING(task_id)
 WHERE (child.work_key=s.work_key OR child.estimate->'inputs'->>'OriginKey'=s.work_key)
 AND i.processed_at<=$3 AND i.has_confirmed
 AND NOT EXISTS(SELECT 1 FROM discovery.inbox conflict WHERE conflict.task_id=child.task_id AND (conflict.processed_at IS NULL OR conflict.conflicting)))
 ORDER BY (s.spec->'payload'->>'start_id')::bigint LIMIT 5`, rangeID, high, asOf)
		if err != nil {
			return out, err
		}
		for rows.Next() {
			var key d.WorkKey
			if err = rows.Scan(&key); err != nil {
				rows.Close()
				return out, err
			}
			out.BatchKeys = append(out.BatchKeys, key)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return out, err
		}
		// 只统计每个原批次中每个作品的首个确认结果；补存不能重复贡献发现收益。
		for _, key := range out.BatchKeys {
			var accessible, inaccessible d.Count
			err = s.DB.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE outcome<>'inaccessible'),
 count(*) FILTER (WHERE outcome='inaccessible') FROM (
 SELECT DISTINCT ON (r."ProjectID") r."Outcome" AS outcome
 FROM discovery.submissions s JOIN discovery.inbox i USING(task_id)
 CROSS JOIN LATERAL jsonb_to_recordset(i.facts->'items') AS r("ProjectID" bigint,"Outcome" text)
 WHERE (s.work_key=$1 OR s.estimate->'inputs'->>'OriginKey'=$1) AND i.processed_at<=$2 AND i.has_confirmed
 AND NOT EXISTS(SELECT 1 FROM discovery.inbox conflict WHERE conflict.task_id=s.task_id AND (conflict.processed_at IS NULL OR conflict.conflicting))
 AND r."Outcome" IN ('saved','unchanged','save_failed','inaccessible')
 ORDER BY r."ProjectID",i.processed_at,i.event_id) confirmed`, key, asOf).Scan(&accessible, &inaccessible)
			if err != nil {
				return out, err
			}
			out.Accessible += accessible
			out.Inaccessible += inaccessible
		}
	}
	var err error
	out.History, err = s.usageHistory(ctx, out, c.Group())
	return out, err
}

// 中位数只取中间一至两条原始分数。上传量按相同对象数求和，
// 在 Go 中合并分数，避免数据库除法舍入导致向上取整多算一个单位。
func (s *Store) usageHistory(ctx context.Context, in d.ScanInput, group d.Group) (*d.UsageHistory, error) {
	var band any
	if in.Follow != nil {
		band = in.Follow.Band
	}
	rows, err := s.DB.QueryContext(ctx, `WITH samples AS (
 SELECT task_id,objects,concurrency,band,download_bytes AS download,upload_bytes AS upload,
        worker_ms AS worker,CASE WHEN succeeded THEN duration_ms END AS duration
 FROM discovery.usage_samples
 WHERE group_name=$5 AND execution_mode=$3 AND objects>0
 AND applied_at<=$1 AND occurred_at >= $2 AND occurred_at < $1 AND NOT conflicted
 AND NOT EXISTS (
     SELECT 1 FROM discovery.inbox other
     WHERE other.task_id=usage_samples.task_id
       AND (other.processed_at IS NULL OR other.conflicting)
 )
), ranked AS (
 SELECT v.*, count(*) OVER part AS n,
 row_number() OVER (part ORDER BY amount::numeric(60,36)/base) AS pos
 FROM samples CROSS JOIN LATERAL (VALUES
 ('download',CASE WHEN $6::int IS NULL OR band=$6 THEN download END,objects,0),('worker',CASE WHEN $6::int IS NULL OR band=$6 THEN worker END,objects,0),
 ('duration',CASE WHEN duration>0 AND ($5='scratch-refresh' OR (concurrency>0 AND
 width_bucket(objects,ARRAY[11,101,1001]::bigint[])=width_bucket($4::bigint,ARRAY[11,101,1001]::bigint[])
 )) THEN duration END,1,CASE WHEN $5='scratch-refresh' THEN 0 ELSE concurrency END)
 ) AS v(kind,amount,base,workers)
 WHERE amount IS NOT NULL
 WINDOW part AS (PARTITION BY kind,workers)
)
SELECT kind,workers,n,amount::text,base FROM ranked WHERE pos BETWEEN (n+1)/2 AND (n+2)/2
	UNION ALL SELECT 'upload',0,count(*),sum(upload)::text,objects FROM samples WHERE upload IS NOT NULL GROUP BY objects
UNION ALL SELECT 'tasks',0,count(*),'0',1 FROM samples`, in.AsOf, in.AsOf.Add(-30*24*time.Hour), in.Mode, in.Objects, group, band)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	h := &d.UsageHistory{Durations: make(map[d.Count]d.UsageStatistic)}
	total := new(big.Rat)
	for rows.Next() {
		var kind, raw string
		var workers, n d.Count
		var base int64
		if err := rows.Scan(&kind, &workers, &n, &raw, &base); err != nil {
			return nil, err
		}
		if kind == "tasks" {
			h.Tasks = n
			continue
		}
		value, ok := new(big.Rat).SetString(raw)
		if !ok || base <= 0 || value.Sign() < 0 {
			return nil, fmt.Errorf("invalid %s sample", kind)
		}
		value.Quo(value, big.NewRat(base, 1))
		if kind == "upload" {
			total.Add(total, value)
			h.Upload.Count += n
			continue
		}
		var stat d.UsageStatistic
		switch kind {
		case "download":
			stat = h.Download
		case "worker":
			stat = h.Worker
		case "duration":
			stat = h.Durations[workers]
		}
		if stat.Rate != nil {
			value.Add(value, stat.Rate)
			value.Quo(value, big.NewRat(2, 1))
		}
		stat = d.UsageStatistic{Count: n, Rate: value}
		switch kind {
		case "download":
			h.Download = stat
		case "worker":
			h.Worker = stat
		case "duration":
			h.Durations[workers] = stat
		}
	}
	if h.Upload.Count > 0 {
		h.Upload.Rate = total.Quo(total, big.NewRat(int64(h.Upload.Count), 1))
	}
	return h, rows.Err()
}

func (s *Store) retryTime(retry d.RetryRound, atTime time.Time) (d.RetryRound, *time.Time, error) {
	var next *time.Time
	if retry < 3 {
		retry++
		ceiling := time.Duration(60*(1<<(retry-1))) * time.Second
		wait := time.Duration(rand.Int64N(int64(ceiling) + 1))
		if s.RetryDelay != nil {
			wait = s.RetryDelay(retry)
		}
		if wait < 0 || wait > ceiling {
			return retry, nil, fmt.Errorf("invalid retry delay")
		}
		at := atTime.Add(wait)
		next = &at
	}
	return retry, next, nil
}
