package postgres

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

const availableTarget = `t.task_type='scratch.project.metadata.v1' AND t.next_check_at IS NOT NULL
 AND NOT EXISTS (SELECT 1 FROM discovery.submissions s WHERE s.target_id=t.target_id AND s.applied_at IS NULL)
 AND NOT EXISTS (SELECT 1 FROM discovery.pending_ids p WHERE p.members @> t.project_id)`

func (s *Store) FollowCandidate(ctx context.Context, group d.Group, limit int, now time.Time, track bool) (*d.Candidate, error) {
	if limit < 1 || limit > d.MaxBatchSize {
		return nil, d.ErrConflict
	}
	if group == d.GroupRefresh {
		var target d.TargetGeneration
		var id d.ProjectID
		var band sql.NullInt64
		var c d.Candidate
		err := s.DB.QueryRowContext(ctx, `SELECT t.target_id,t.generation+1,t.project_id,t.next_check_at,t.last_success_at,t.retry_round,t.recovery_ref,
 CASE WHEN t.retry_round>0 THEN (s.estimate#>>'{inputs,Follow,Band}')::int END
 FROM discovery.targets t LEFT JOIN discovery.submissions s ON s.target_id=t.target_id AND s.generation=t.generation
 WHERE `+availableTarget+` AND t.next_check_at<=$1 AND ($2 OR t.retry_round>0)
 ORDER BY t.next_check_at,t.target_id LIMIT 1`, now, track).Scan(&target.TargetID, &target.Generation, &id, &c.EligibleAt, &c.Previous, &c.RetryRound, &c.RecoveryRef, &band)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		c.Target = &target
		c.IDs = []d.ProjectID{id}
		if band.Valid {
			c.Band = int(band.Int64)
		} else if c.Previous != nil {
			c.Band = d.IntervalBand(group, now.Sub(*c.Previous))
		}
		return &c, nil
	}
	if group != d.GroupRescan {
		return nil, d.ErrConflict
	}
	// 先按集合到期时间选档，再在同档内按到期时间和作品 ID 组批。
	rows, err := s.DB.QueryContext(ctx, `WITH due AS (
 SELECT p.*,CASE WHEN reason='inaccessible' THEN
 width_bucket(extract(epoch from ($1::timestamptz-last_inaccessible_at)),array[604800,2592000,7776000,15552000]::numeric[])
 WHEN s.estimate#>>'{inputs,Follow,Band}' ~ '^[1-4]$' THEN (s.estimate#>>'{inputs,Follow,Band}')::int END AS band
 FROM discovery.pending_ids p JOIN discovery.submissions s ON s.work_key=p.last_failure_key
 WHERE claimed_by IS NULL AND next_check_at<=$1 AND
 ((reason='inaccessible' AND last_inaccessible_at<=$1::timestamptz-interval '168 hours')
 OR (reason IN ('unknown','save_failed') AND s.spec->>'group'='scratch-rescan'))),
 first_due AS (SELECT * FROM due WHERE band BETWEEN 1 AND 4 ORDER BY next_check_at,set_id LIMIT 1),
 selected AS MATERIALIZED (
 SELECT p.* FROM due p JOIN first_due f ON p.set_id=f.set_id OR (p.reason='inaccessible' AND f.reason=p.reason AND p.band=f.band)
 ORDER BY p.next_check_at,p.set_id LIMIT $2),
 ranges AS (
 SELECT p.set_id,p.next_check_at,r,
 coalesce(sum(upper(r)-lower(r)) OVER (ORDER BY p.next_check_at,p.set_id,lower(r) ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),0) AS prior
 FROM selected p CROSS JOIN LATERAL unnest(p.members) r)
 SELECT p.set_id,p.next_check_at,p.last_inaccessible_at,p.band,p.reason,p.retry_round,p.origin_key,p.last_failure_key,id
 FROM ranges b JOIN selected p USING(set_id)
 CROSS JOIN LATERAL generate_series(lower(b.r),lower(b.r)+least(upper(b.r)-lower(b.r),$2-b.prior)::bigint-1) id
 WHERE b.prior<$2 ORDER BY p.next_check_at,p.set_id,id`, now, limit)
	if err != nil {
		return nil, err
	}
	var c d.Candidate
	for rows.Next() {
		var set d.SetID
		var id d.ProjectID
		if err = rows.Scan(&set, &c.EligibleAt, &c.Previous, &c.Band, &c.Reason, &c.RetryRound, &c.OriginKey, &c.FailureKey, &id); err != nil {
			rows.Close()
			return nil, err
		}
		if c.SetID == 0 {
			c.SetID = set
		}
		c.IDs = append(c.IDs, id)
		if c.Reason == d.PendingInaccessible {
			if len(c.Parts) == 0 || c.Parts[len(c.Parts)-1].SetID != set {
				c.Parts = append(c.Parts, d.RescanPart{
					SetID: set,
					Due:   c.EligibleAt,
				})
			}
			part := &c.Parts[len(c.Parts)-1]
			part.IDs = append(part.IDs, id)
		}
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if c.SetID == 0 {
		return nil, nil
	}
	if len(c.Parts) > 0 {
		c.OriginKey = ""
		c.FailureKey = ""
	}
	slices.Sort(c.IDs)
	if c.Reason == d.PendingSaveFailed {
		if err = s.recovery(ctx, &c); err != nil {
			return nil, err
		}
	}
	return &c, nil
}

func claimRefresh(ctx context.Context, tx *sql.Tx, c d.Candidate) error {
	res, err := tx.ExecContext(ctx, `UPDATE discovery.targets t SET generation=generation+1
 WHERE `+availableTarget+` AND target_id=$1 AND generation+1=$2 AND next_check_at=$3 AND project_id=$4
 AND retry_round=$5 AND recovery_ref IS NOT DISTINCT FROM $6 AND last_success_at IS NOT DISTINCT FROM $7`,
		c.Target.TargetID, c.Target.Generation, c.EligibleAt, c.IDs[0], c.RetryRound, c.RecoveryRef, c.Previous)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return d.ErrStaleCandidate
	}
	return nil
}

func (s *Store) followBase(ctx context.Context, c d.Candidate) (*d.FollowHistory, error) {
	f := &d.FollowHistory{
		Group:    c.Group(),
		Band:     c.Band,
		Previous: c.Previous,
	}
	if f.Group == d.GroupRescan && c.RetryRound > 0 {
		if err := s.DB.QueryRowContext(ctx, `SELECT coalesce((estimate#>>'{inputs,Follow,Recovered}')::boolean,false) FROM discovery.submissions WHERE work_key=$1`, c.FailureKey).Scan(&f.Recovered); err != nil {
			return nil, err
		}
		f.Recovered = f.Recovered || c.Reason == d.PendingSaveFailed
	}
	return f, nil
}

func (s *Store) followHistory(ctx context.Context, c d.Candidate, now time.Time) (*d.FollowHistory, error) {
	f, err := s.followBase(ctx, c)
	if err != nil {
		return nil, err
	}
	if f.Group == d.GroupRefresh && f.Previous == nil {
		return f, nil
	}
	days := 30
	if f.Group == d.GroupRescan {
		days = 90
	}
	err = s.DB.QueryRowContext(ctx, `WITH samples AS (
 SELECT (s.estimate#>>'{inputs,Follow,Band}')::int band,
 (s.spec#>>'{payload,project_ids,0}')::bigint project,
 i.follow_positive a,i.follow_total b
 FROM discovery.submissions s JOIN discovery.inbox i USING(task_id)
 WHERE s.spec->>'group'=$1 AND i.result_at>=$2 AND i.result_at<$3 AND i.processed_at<=$3 AND i.follow_total>0
 AND NOT EXISTS(SELECT 1 FROM discovery.inbox x WHERE x.task_id=s.task_id AND (x.conflicting OR x.processed_at IS NULL)))
 SELECT coalesce(sum(a) FILTER(WHERE band=$4 AND ($1='scratch-rescan' OR project=$5)),0),
 coalesce(sum(b) FILTER(WHERE band=$4 AND ($1='scratch-rescan' OR project=$5)),0),
 coalesce(sum(a),0),coalesce(sum(b),0) FROM samples WHERE $1='scratch-rescan' OR band=$4`,
		f.Group, now.Add(-time.Duration(days)*24*time.Hour), now, f.Band, c.IDs[0]).Scan(&f.Positive, &f.Total, &f.AllPositive, &f.AllTotal)
	return f, err
}
