package postgres

import (
	"cmp"
	"context"
	"database/sql"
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

func (s Store) Apply(ctx context.Context, event d.InboxEvent, items []d.MetadataResult, track []d.TaskType, now time.Time) error {
	if err := validateEvent(event); err != nil {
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
	stored, _, err := readEvent(tx.QueryRowContext(ctx, `SELECT `+eventColumns+` FROM discovery.inbox WHERE event_id=$1 FOR UPDATE`, event.ID))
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
	if !sameEvent(stored, event) {
		return d.ErrConflict
	}
	if stored.ProcessedAt != nil {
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
	if p.RecoveryRef != nil {
		var failureKey d.WorkKey
		if err = tx.QueryRowContext(ctx, `SELECT last_failure_key FROM discovery.pending_ids WHERE claimed_by=$1`, sub.WorkKey).Scan(&failureKey); err != nil {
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
	origin := in.OriginKey
	if origin == "" {
		origin = sub.WorkKey
	}
	var since, last *time.Time
	var rescanRound int32
	if p.Range == nil {
		var setID int64
		err = tx.QueryRowContext(ctx, `SELECT set_id,inaccessible_since,last_inaccessible_at,rescan_round FROM discovery.pending_ids WHERE claimed_by=$1 FOR UPDATE`, sub.WorkKey).Scan(&setID, &since, &last, &rescanRound)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `DELETE FROM discovery.pending_ids WHERE set_id=$1`, setID)
		if err != nil {
			return err
		}
	}
	counts := d.MetadataFacts{}
	type pendingKey struct {
		reason   d.PendingReason // 同一待办集合的失败原因
		observed time.Time       // 不可访问的观察时间，其他原因使用零值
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
	for i := range items {
		item := &items[i]
		switch item.Outcome {
		case d.OutcomeSaved, d.OutcomeUnchanged:
			counts.Accessible++
			counts.Saved++
			if *item.IndexedNew {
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
			reason: reason,
			retry:  retry,
		}
		if reason == d.PendingInaccessible {
			key.observed = *item.ObservedAt
			key.retry = 0
			key.next = item.ObservedAt.Add(7 * 24 * time.Hour)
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
		first, recent := since, last
		if key.reason == d.PendingInaccessible {
			if first == nil {
				first = &key.observed
			}
			recent = &key.observed
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO discovery.pending_ids(origin_key,reason,members,inaccessible_since,last_inaccessible_at,rescan_round,retry_round,next_check_at,last_failure_key) VALUES($1,$2,$3::int8multirange,$4,$5,$6,$7,$8,$9)`, origin, key.reason, members(ids), first, recent, rescanRound, key.retry, due, sub.WorkKey)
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
	_, err = tx.ExecContext(ctx, `UPDATE discovery.submissions SET actual_usage=$2,actual_duration_ms=$3,applied_at=$4 WHERE work_key=$1`, sub.WorkKey, usage, event.Facts.ActualDurationMS, now)
	if err != nil {
		return err
	}
	facts := factsOut(event.Facts)
	facts.Items = resultItems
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
	if counts.Accessible > 0 {
		if err := writeTargets(ctx, tx, event.ID, track, p.Range == nil); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// writeTargets 复用本事务刚写入的原始明细。补存即使已取消跟踪也要更新已有目标。
func writeTargets(ctx context.Context, tx *sql.Tx, eventID d.EventID, track []d.TaskType, retry bool) error {
	metadata := slices.Contains(track, d.TaskMetadata)
	if metadata || retry {
		_, err := tx.ExecContext(ctx, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,observed_ref,applied_ref,last_observed_at,last_success_at,recovery_ref)
 SELECT r."ProjectID",'scratch.project.metadata.v1','',
 CASE WHEN r."Outcome"='save_failed' THEN 'blocked' ELSE 'ungraded' END,
 r."ObservationRef", CASE WHEN r."Outcome"<>'save_failed' THEN r."ObservationRef" END,
 r."ObservedAt", CASE WHEN r."Outcome"<>'save_failed' THEN r."ObservedAt" END, r."RecoveryRef"
 FROM discovery.inbox i CROSS JOIN LATERAL jsonb_to_recordset(i.facts->'items') AS r(
 "ProjectID" bigint, "Outcome" text, "ObservationRef" text, "ObservedAt" timestamptz, "RecoveryRef" text)
 WHERE i.event_id=$1 AND r."Outcome" IN ('saved','unchanged','save_failed')
 AND ($2 OR EXISTS (SELECT 1 FROM discovery.targets WHERE project_id=r."ProjectID" AND task_type='scratch.project.metadata.v1' AND item_key=''))
 ON CONFLICT(project_id,task_type,item_key) DO UPDATE SET status=excluded.status,observed_ref=excluded.observed_ref,
 applied_ref=coalesce(excluded.applied_ref,discovery.targets.applied_ref),last_observed_at=excluded.last_observed_at,
 last_success_at=coalesce(excluded.last_success_at,discovery.targets.last_success_at),recovery_ref=excluded.recovery_ref
 WHERE discovery.targets.last_observed_at IS NULL OR discovery.targets.last_observed_at<=excluded.last_observed_at`, eventID, metadata)
		if err != nil {
			return err
		}
	}
	for _, task := range track {
		var key d.ItemKey
		switch task {
		case d.TaskArchive:
			key = d.ArchiveCheckItem
		case d.TaskComments:
			key = d.RootCommentsItem
		default:
			continue
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO discovery.targets(project_id,task_type,item_key,status)
 SELECT r."ProjectID",$2,$3,'active' FROM discovery.inbox i
 CROSS JOIN LATERAL jsonb_to_recordset(i.facts->'items') AS r("ProjectID" bigint,"Outcome" text)
 WHERE i.event_id=$1 AND r."Outcome" IN ('saved','unchanged') ON CONFLICT DO NOTHING`, eventID, task, key)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s Store) EstimateInput(ctx context.Context, c d.Candidate, asOf time.Time) (d.ScanInput, error) {
	out := d.ScanInput{
		Objects: c.Objects(),
		AsOf:    asOf,
		Mode:    c.Mode(),
	}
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
	out.History, err = s.usageHistory(ctx, out)
	return out, err
}

// 中位数只取中间一至两条原始分数。上传量按相同对象数求和，
// 在 Go 中合并分数，避免数据库除法舍入导致向上取整多算一个单位。
func (s Store) usageHistory(ctx context.Context, in d.ScanInput) (*d.UsageHistory, error) {
	rows, err := s.DB.QueryContext(ctx, `WITH samples AS (
 SELECT DISTINCT ON (s.task_id) s.task_id,
 (s.estimate#>>'{inputs,Objects}')::bigint AS objects,
 (s.estimate#>>'{inputs,Concurrency}')::bigint AS concurrency,
 (s.actual_usage->>'download_bytes')::bigint AS download,
 (s.actual_usage->>'upload_bytes')::bigint AS upload,
 (s.actual_usage->>'worker_ms')::bigint AS worker,
 CASE WHEN i.task_status='succeeded' AND i.all_resolved THEN s.actual_duration_ms END AS duration
 FROM discovery.submissions s JOIN discovery.inbox i USING(task_id)
 WHERE s.spec->>'group'='scratch-discovery' AND s.spec->>'task_type'='scratch.project.metadata.v1'
 AND s.estimate#>>'{inputs,Usage,ExecutionMode}'=$3 AND (s.estimate#>>'{inputs,Objects}')::bigint>0
 AND s.applied_at<=$1 AND i.processed_at<=$1 AND i.result_at >= $2 AND i.result_at < $1
 AND NOT EXISTS(SELECT 1 FROM discovery.inbox conflict WHERE conflict.task_id=s.task_id AND (conflict.processed_at IS NULL OR conflict.conflicting))
 ORDER BY s.task_id,i.processed_at,i.event_id
), ranked AS (
 SELECT v.*, count(*) OVER part AS n,
 row_number() OVER (part ORDER BY amount::numeric(60,36)/base) AS pos
 FROM samples CROSS JOIN LATERAL (VALUES
 ('download',download,objects,0),('worker',worker,objects,0),
 ('duration',CASE WHEN duration>0 AND concurrency>0 AND
 width_bucket(objects,ARRAY[11,101,1001]::bigint[])=width_bucket($4::bigint,ARRAY[11,101,1001]::bigint[])
 THEN duration END,1,concurrency)
 ) AS v(kind,amount,base,workers)
 WHERE amount IS NOT NULL
 WINDOW part AS (PARTITION BY kind,workers)
)
SELECT kind,workers,n,amount::text,base FROM ranked WHERE pos BETWEEN (n+1)/2 AND (n+2)/2
UNION ALL SELECT 'upload',0,count(*),sum(upload)::text,objects FROM samples WHERE upload IS NOT NULL GROUP BY objects
UNION ALL SELECT 'tasks',0,count(*),'0',1 FROM samples`, in.AsOf, in.AsOf.Add(-30*24*time.Hour), in.Mode, in.Objects)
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
