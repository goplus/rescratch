package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/lib/pq"
)

// 先在锁外估值，再按目标顺序复核整个小段。只在事务提交后发布内存中的成员与资源累计值。
func (s *Store) ClaimCollectionBatch(ctx context.Context, b *d.DispatchBatch, g d.Group, limit int, now time.Time, cold d.CollectionDefaults, provider d.UsageDefaults) (bool, bool, error) {
	if g != d.GroupArchive && g != d.GroupComments || limit < 1 || limit > 64 {
		return false, false, d.ErrConflict
	}
	task, _ := g.TaskType()
	started := time.Now()
	rows, err := s.DB.QueryContext(ctx, collectionCandidate(g)+" ORDER BY next_check_at,target_id LIMIT $4", task, now, g, limit)
	if err != nil {
		return false, false, err
	}
	defer rows.Close()
	var candidates []collectionTarget
	for rows.Next() {
		t, err := readTarget(rows)
		if err != nil {
			return false, false, err
		}
		candidates = append(candidates, t)
	}
	if err = rows.Err(); err != nil {
		return false, false, err
	}
	if timing, ok := s.Timing.(d.TimingRecorder); ok {
		timing.RecordStage(d.StageTiming{Started: started, Group: g, Stage: d.StageCandidate, Duration: time.Since(started)})
	}
	if len(candidates) == 0 {
		return false, false, nil
	}
	local := *s
	local.batch = b
	draft := *b
	type member struct {
		Target         d.TargetID
		Key            d.WorkKey
		Spec, Estimate json.RawMessage
		Created        time.Time
	}
	var data []member
	var ids []int64
	original := map[d.TargetID]collectionTarget{}
	for _, t := range candidates {
		if len(data) > 0 && time.Since(started) >= time.Second {
			break
		}
		if g == d.GroupArchive && t.modified != nil && t.recovery == nil {
			if s.CurrentArchive == nil {
				return false, false, d.ErrConflict
			}
			current, lookupErr := s.CurrentArchive(ctx, t.project, *t.modified)
			if current != nil || lookupErr != nil {
				if len(data) > 0 {
					break
				}
				local.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) { return current, lookupErr }
				_, progress, err := local.claimTarget(ctx, g, now, cold, provider, t)
				if errors.Is(err, errPrefetchChanged) {
					err = d.ErrStaleCandidate
				}
				return progress, progress, err
			}
		}
		before := draft
		sub, err := s.prepareCollection(ctx, g, t, now, cold, provider, &draft)
		if errors.Is(err, d.ErrStaleCandidate) && len(data) > 0 {
			draft = before
			break
		}
		if err != nil {
			return false, false, err
		}
		spec, err := encodeSpec(sub.Spec)
		if err != nil {
			return false, false, err
		}
		estimate, err := encodeEstimate(sub.Estimate)
		if err != nil {
			return false, false, err
		}
		data = append(data, member{t.id, sub.WorkKey, spec, estimate, sub.CreatedAt})
		draft.Members = append(draft.Members, *sub)
		ids = append(ids, int64(t.id))
		original[t.id] = t
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return false, false, err
	}
	tx, record, err := s.beginLocked(ctx)
	if err != nil {
		return false, false, err
	}
	defer record()
	defer tx.Rollback()
	if err = local.checkBatch(ctx, tx, g); err != nil {
		return false, false, err
	}
	locked, err := tx.QueryContext(ctx, collectionCandidate(g)+" AND t.target_id=ANY($4) ORDER BY t.target_id FOR UPDATE", task, now, g, pq.Array(ids))
	if err != nil {
		return false, false, err
	}
	defer locked.Close()
	for locked.Next() {
		t, err := readTarget(locked)
		if err != nil {
			return false, false, err
		}
		if !reflect.DeepEqual(t, original[t.id]) {
			return false, false, d.ErrStaleCandidate
		}
		delete(original, t.id)
	}
	if err = locked.Err(); err != nil {
		return false, false, err
	}
	if len(original) != 0 {
		return false, false, d.ErrStaleCandidate
	}
	var count int
	err = tx.QueryRowContext(ctx, `WITH v AS MATERIALIZED (SELECT * FROM jsonb_to_recordset($1) x("Target" bigint,"Key" text,"Spec" jsonb,"Estimate" jsonb,"Created" timestamptz)),
 claimed AS (UPDATE discovery.targets t SET generation=generation+1 FROM v WHERE t.target_id="Target" RETURNING t.target_id,t.generation),
 added AS (INSERT INTO discovery.submissions(work_key,target_id,generation,spec,estimate,created_at,batch_key)
 SELECT "Key",target_id,generation,"Spec","Estimate","Created",$2 FROM v JOIN claimed ON target_id="Target" RETURNING work_key)
 UPDATE discovery.dispatch_batches SET member_count=member_count+(SELECT count(*) FROM added) WHERE work_key=$2 RETURNING member_count`, string(raw), b.Key).Scan(&count)
	if err != nil {
		return false, false, err
	}
	if count != len(draft.Members) {
		return false, false, d.ErrStaleCandidate
	}
	if err = tx.Commit(); err != nil {
		return false, false, err
	}
	*b = draft
	return true, false, nil
}
