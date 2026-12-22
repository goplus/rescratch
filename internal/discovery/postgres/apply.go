package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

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

func (s *Store) Apply(ctx context.Context, event d.InboxEvent, items []d.MetadataResult, track []d.TaskType, now time.Time) error {
	if err := validateEvent(event); err != nil {
		return err
	}
	plan, err := s.planHeat(ctx, items, slices.Contains(track, d.TaskMetadata))
	if err != nil {
		return err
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
		slices.SortFunc(items, func(a, b d.MetadataResult) int {
			if a.ProjectID < b.ProjectID {
				return -1
			}
			if a.ProjectID > b.ProjectID {
				return 1
			}
			return 0
		})
		if !sameEvent(prior, event) || !reflect.DeepEqual(priorItems, items) {
			return d.ErrConflict
		}
		_, err = tx.ExecContext(ctx, `UPDATE discovery.inbox SET processed_at=$2 WHERE event_id=$1`, event.ID, now)
		if err != nil {
			return err
		}
		return tx.Commit()
	}
	p := sub.Spec.Payload.(d.MetadataPayload)
	if p.Range != nil && p.Range.High-p.Range.Low >= 1_000_000 {
		return fmt.Errorf("batch exceeds result limit")
	}
	if err = d.ValidateResults(payloadIDs(p), items); err != nil {
		return err
	}
	slices.SortFunc(items, func(a, b d.MetadataResult) int {
		if a.ProjectID < b.ProjectID {
			return -1
		}
		if a.ProjectID > b.ProjectID {
			return 1
		}
		return 0
	})
	var evidence []d.MetadataResult
	if sub.Target != nil {
		var gen d.Generation
		if err = tx.QueryRowContext(ctx, `SELECT generation FROM discovery.targets WHERE target_id=$1 FOR UPDATE`, sub.Target.TargetID).Scan(&gen); err != nil {
			return err
		}
		if gen != sub.Target.Generation {
			return d.ErrStaleCandidate
		}
	}
	if p.RecoveryRef != nil {
		var failureKey d.WorkKey
		if sub.Target != nil {
			err = tx.QueryRowContext(ctx, `SELECT work_key FROM discovery.submissions WHERE target_id=$1 AND generation=$2`, sub.Target.TargetID, sub.Target.Generation-1).Scan(&failureKey)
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
	var next *time.Time
	if retry < 3 {
		retry++
		ceiling := time.Duration(60*(1<<(retry-1))) * time.Second
		wait := time.Duration(rand.Int64N(int64(ceiling) + 1))
		if s.RetryDelay != nil {
			wait = s.RetryDelay(retry)
		}
		if wait < 0 || wait > ceiling {
			return fmt.Errorf("invalid retry delay")
		}
		at := event.Facts.OccurredAt.Add(wait)
		next = &at
	}
	for _, item := range items {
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
		if item.Outcome == d.OutcomeSaved || item.Outcome == d.OutcomeUnchanged || item.Outcome == d.OutcomeSaveFailed {
			tracking := slices.Contains(track, d.TaskMetadata)
			if tracking || p.Range == nil {
				status := d.TargetUngraded
				var applied *d.ObservationRef
				var success *time.Time
				if item.Outcome == d.OutcomeSaveFailed {
					status = d.TargetBlocked
				} else if item.Snapshot != nil {
					applied = item.ObservationRef
					success = item.ObservedAt
				}
				result, writeErr := tx.ExecContext(ctx, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,observed_ref,applied_ref,last_observed_at,last_success_at,recovery_ref,next_check_at)
 SELECT $1,'scratch.project.metadata.v1','',$2,$3,$4,$5,$6,$7,CASE WHEN $2='blocked' THEN NULL ELSE $5::timestamptz END
 WHERE $8 OR EXISTS (SELECT 1 FROM discovery.targets WHERE project_id=$1 AND task_type='scratch.project.metadata.v1' AND item_key='')
 ON CONFLICT(project_id,task_type,item_key) DO UPDATE SET status=excluded.status,observed_ref=excluded.observed_ref,
 applied_ref=coalesce(excluded.applied_ref,discovery.targets.applied_ref),last_observed_at=excluded.last_observed_at,
 last_success_at=coalesce(excluded.last_success_at,discovery.targets.last_success_at),recovery_ref=excluded.recovery_ref,
 next_check_at=excluded.next_check_at,retry_round=0
 WHERE (discovery.targets.last_observed_at IS NULL OR discovery.targets.last_observed_at<=excluded.last_observed_at)
 AND (discovery.targets.heat_updated_at IS NULL OR discovery.targets.heat_updated_at<excluded.last_observed_at)`, item.ProjectID, status, item.ObservationRef, applied, item.ObservedAt, success, item.RecoveryRef, tracking)
				if writeErr != nil {
					return writeErr
				}
				if n, _ := result.RowsAffected(); n == 0 {
					delete(plan.decisions, item.ProjectID)
					if sub.Target != nil {
						continue
					}
				} else if item.Outcome != d.OutcomeSaveFailed {
					if err = plan.apply(ctx, tx, item); err != nil {
						return err
					}
					if sub.Target != nil && item.Changed != nil && plan.prior[item.ProjectID].updated != nil {
						follow.Total++
						if *item.Changed {
							follow.Positive++
						}
					}
				}
			}
			if item.Outcome != d.OutcomeSaveFailed {
				for _, task := range track {
					key := d.ItemKey("")
					switch task {
					case d.TaskArchive:
						key = d.ArchiveCheckItem
					case d.TaskComments:
						key = d.RootCommentsItem
					default:
						continue
					}
					_, err = tx.ExecContext(ctx, `INSERT INTO discovery.targets(project_id,task_type,item_key,status) VALUES($1,$2,$3,'active') ON CONFLICT DO NOTHING`, item.ProjectID, task, key)
					if err != nil {
						return err
					}
				}
			}
		}
		if item.Outcome == d.OutcomeUnknown && p.RecoveryRef != nil {
			for _, prior := range evidence {
				if prior.ProjectID != item.ProjectID {
					continue
				}
				item.ObservedAt = prior.ObservedAt
				item.ObservationRef = prior.ObservationRef
				item.RecoveryRef = prior.RecoveryRef
				break
			}
			for i := range items {
				if items[i].ProjectID == item.ProjectID {
					items[i] = item
					break
				}
			}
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
			if p.RecoveryRef != nil {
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
		} else if next != nil {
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
	return tx.Commit()
}

func (s *Store) EstimateInput(ctx context.Context, c d.Candidate, asOf time.Time) (d.ScanInput, error) {
	out := d.ScanInput{
		Objects: c.Objects(),
		AsOf:    asOf,
		Mode:    c.Mode(),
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
 WHERE child.spec->>'group'='scratch-discovery' AND (child.work_key=s.work_key OR child.estimate->'inputs'->>'OriginKey'=s.work_key)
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
		for _, key := range out.BatchKeys {
			rows, err := s.DB.QueryContext(ctx, `SELECT i.facts FROM discovery.submissions s JOIN discovery.inbox i USING(task_id)
 WHERE s.spec->>'group'='scratch-discovery' AND (s.work_key=$1 OR s.estimate->'inputs'->>'OriginKey'=$1) AND i.processed_at<=$2 AND i.has_confirmed
 AND NOT EXISTS(SELECT 1 FROM discovery.inbox conflict WHERE conflict.task_id=s.task_id AND (conflict.processed_at IS NULL OR conflict.conflicting))
 ORDER BY i.processed_at,i.event_id`, key, asOf)
			if err != nil {
				return out, err
			}
			seen := map[d.ProjectID]bool{}
			for rows.Next() {
				var raw []byte
				if err = rows.Scan(&raw); err != nil {
					rows.Close()
					return out, err
				}
				var facts factsJSON
				if err = json.Unmarshal(raw, &facts); err != nil {
					rows.Close()
					return out, err
				}
				for _, item := range facts.Items {
					if seen[item.ProjectID] {
						continue
					}
					switch item.Outcome {
					case d.OutcomeSaved, d.OutcomeUnchanged, d.OutcomeSaveFailed:
						out.Accessible++
						seen[item.ProjectID] = true
					case d.OutcomeInaccessible:
						out.Inaccessible++
						seen[item.ProjectID] = true
					}
				}
			}
			err = rows.Err()
			rows.Close()
			if err != nil {
				return out, err
			}
		}
	}
	rows, err := s.DB.QueryContext(ctx, `SELECT s.task_id,s.estimate#>>'{inputs,Objects}',
 s.estimate#>>'{inputs,Usage,ExecutionMode}',s.estimate#>>'{inputs,Concurrency}',s.estimate#>>'{inputs,Follow,Band}',
 s.actual_usage,s.actual_duration_ms,s.applied_at,i.result_at,i.task_status='succeeded' AND i.all_resolved
 FROM discovery.submissions s JOIN discovery.inbox i USING(task_id)
 WHERE s.spec->>'group'=$3 AND s.spec->>'task_type'='scratch.project.metadata.v1'
 AND s.applied_at<=$1 AND i.processed_at<=$1 AND i.result_at >= $2 AND i.result_at < $1
 AND NOT EXISTS(SELECT 1 FROM discovery.inbox conflict WHERE conflict.task_id=s.task_id AND (conflict.processed_at IS NULL OR conflict.conflicting))`, asOf, asOf.Add(-30*24*time.Hour), c.Group())
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var sample d.UsageSample
		var usageRaw []byte
		if err := rows.Scan(&sample.TaskID, &sample.Objects, &sample.Mode, &sample.Concurrency, &sample.Band,
			&usageRaw, &sample.DurationMS, &sample.AppliedAt, &sample.OccurredAt, &sample.Succeeded); err != nil {
			return out, err
		}
		if len(usageRaw) > 0 {
			var u usageJSON
			if err = json.Unmarshal(usageRaw, &u); err != nil {
				return out, err
			}
			sample.Usage = u.domain()
		}
		out.Samples = append(out.Samples, sample)
	}
	return out, rows.Err()
}
