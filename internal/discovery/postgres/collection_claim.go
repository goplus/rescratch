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
	var currentByID map[d.ProjectID]*d.ArchiveResult
	incremental := map[d.ProjectID]bool{}
	if g == d.GroupArchive {
		var projects []int64
		modified := map[d.ProjectID]time.Time{}
		for _, t := range candidates {
			projects = append(projects, int64(t.project))
			if t.modified != nil && t.recovery == nil {
				modified[t.project] = *t.modified
			}
		}
		if len(modified) > 0 && s.CurrentArchives != nil {
			currentByID, err = s.CurrentArchives(ctx, modified)
			if err != nil {
				if ctx.Err() != nil {
					return false, false, ctx.Err()
				}
				// 旧 Archive 或单个异常对象不能阻塞本段其他目标。
				currentByID = nil
			}
		}
		previous, err := s.DB.QueryContext(ctx, `SELECT DISTINCT project_id FROM discovery.targets WHERE project_id=ANY($1) AND task_type=$2 AND item_key<>'check' AND last_success_at IS NOT NULL`, pq.Array(projects), task)
		if err != nil {
			return false, false, err
		}
		defer previous.Close()
		for previous.Next() {
			var id d.ProjectID
			if err = previous.Scan(&id); err != nil {
				return false, false, err
			}
			incremental[id] = true
		}
		if err = previous.Err(); err != nil {
			return false, false, err
		}
	}
	progress := false
	preparedAt := time.Now()
	draft := *b
	type member struct {
		Target         d.TargetID
		Key            d.WorkKey
		Spec, Estimate json.RawMessage
		Created        time.Time
	}
	var data []member
	type hit struct {
		Target  d.TargetID
		Project d.ProjectID
		Version d.VersionID
		At      time.Time
	}
	var hits []hit
	var ids []int64
	original := map[d.TargetID]collectionTarget{}
	for i, t := range candidates {
		if i > 0 && time.Since(preparedAt) >= time.Second {
			break
		}
		if g == d.GroupArchive && t.modified != nil && t.recovery == nil {
			current := currentByID[t.project]
			var lookupErr error
			if currentByID == nil {
				if s.CurrentArchive == nil {
					return false, false, d.ErrConflict
				}
				current, lookupErr = s.CurrentArchive(ctx, t.project, *t.modified)
			}
			if lookupErr == nil && current != nil && current.Complete && len(current.Missing) == 0 && current.Version.Valid() {
				hits = append(hits, hit{t.id, t.project, current.Version, now})
				ids = append(ids, int64(t.id))
				original[t.id] = t
				continue
			}
			if current != nil || lookupErr != nil {
				if lookupErr != nil && len(ids) > 0 {
					break
				}
				local.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) { return current, lookupErr }
				_, done, err := local.claimTarget(ctx, g, now, cold, provider, t)
				if errors.Is(err, errPrefetchChanged) {
					continue
				}
				if err != nil {
					return false, progress, err
				}
				progress = progress || done
				continue
			}
		}
		before := draft
		prepared := t
		if g == d.GroupArchive {
			prepared.incremental = new(incremental[t.project])
		}
		sub, err := s.prepareCollection(ctx, g, prepared, now, cold, provider, &draft)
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
	if len(ids) == 0 {
		return progress, progress, nil
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return false, false, err
	}
	versions, err := json.Marshal(hits)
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
	// 只关闭本轮实际写入的版本。遇到更新的观察时沿用单项路径，稍后重查。
	if len(hits) > 0 {
		_, err = tx.ExecContext(ctx, completeVersionsSQL+`
        UPDATE discovery.targets t SET status=CASE WHEN versions.project_id IS NULL THEN 'active' ELSE 'done' END,
          next_check_at=CASE WHEN versions.project_id IS NULL THEN $4::timestamptz END
        FROM v LEFT JOIN versions ON versions.project_id=v."Project" AND versions.applied_version_id=v."Version"
        WHERE t.target_id=v."Target"`, string(versions), d.TaskArchive, d.TaskRepair, now.Add(time.Minute))
		if err != nil {
			return false, false, err
		}
		progress = true
		if len(data) == 0 {
			if err = tx.Commit(); err != nil {
				return false, false, err
			}
			return true, true, nil
		}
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
	return true, progress, nil
}
