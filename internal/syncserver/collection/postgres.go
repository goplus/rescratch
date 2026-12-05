package collection

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/archiveerr"
	"github.com/goplus/rescratch/model"
	"github.com/lib/pq"
)

type Postgres struct{ DB *sql.DB }

const maxAuthenticationAttempts = 3

// Before a publication plan exists, the task's claim count bounds authentication retries.
func (p Postgres) settleAccessError(ctx context.Context, run uuid.UUID, id int64, err error) error {
	auth := errors.Is(err, archiveerr.Authentication)
	if !auth && !errors.Is(err, archiveerr.Permission) {
		return err
	}
	result, updateErr := p.DB.ExecContext(ctx, `UPDATE sync.collection_run_results r SET status='failed',finished_at=now(),error_code=$3
 WHERE run_id=$1 AND project_id=$2 AND status IN ('pending','collecting')
 AND (NOT $4::boolean OR (attempt_count >= $5 AND NOT EXISTS (
 SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=r.run_id AND p.project_id=r.project_id)))`,
		run, id, archiveerr.Code(err), auth, maxAuthenticationAttempts)
	if updateErr != nil || !auth {
		return updateErr
	}
	updated, updateErr := result.RowsAffected()
	if updateErr != nil {
		return updateErr
	}
	if updated == 0 {
		return err
	}
	return nil
}

const manifestProjectCount = 1000

func manifestIDs(raw []byte) ([]int64, error) {
	lines := bytes.Split(bytes.TrimSuffix(raw, []byte("\n")), []byte("\n"))
	ids := make([]int64, 0, len(lines))
	seen := make(map[int64]struct{}, len(lines))
	for i, line := range lines {
		id, err := strconv.ParseInt(string(bytes.TrimSuffix(line, []byte("\r"))), 10, 64)
		if err != nil || id <= 0 {
			return nil, fmt.Errorf("invalid project ID at line %d", i+1)
		}
		if _, ok := seen[id]; ok {
			return nil, fmt.Errorf("duplicate project ID at line %d", i+1)
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	return ids, nil
}

func (p Postgres) Start(ctx context.Context, path string, raw []byte, expectedSHA256 string, rps float64, workers int32) (uuid.UUID, error) {
	if rps <= 0 || math.IsNaN(rps) || math.IsInf(rps, 0) || workers <= 0 {
		return uuid.Nil, errors.New("invalid collection settings")
	}
	// 清单摘要按原始字节计算，换行转换也会改变摘要。
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	if digest != expectedSHA256 {
		return uuid.Nil, errors.New("collection manifest SHA-256 mismatch")
	}
	ids, err := manifestIDs(raw)
	if err != nil {
		return uuid.Nil, err
	}
	if len(ids) != manifestProjectCount {
		return uuid.Nil, fmt.Errorf("collection manifest must contain %d project IDs, got %d", manifestProjectCount, len(ids))
	}
	run := uuid.New()
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return uuid.Nil, err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `
		INSERT INTO sync.collection_runs (run_id,config_path,config_sha256,configured_project_count,status,started_at,requested_rps,worker_count)
		VALUES ($1,$2,$3,$4,'running',NOW(),$5,$6)`, run, path, digest, len(ids), rps, workers)
	if err != nil {
		return uuid.Nil, err
	}
	_, err = tx.ExecContext(ctx, `
		INSERT INTO sync.collection_run_results (run_id,project_id,status)
		SELECT $1, project_id, 'pending' FROM unnest($2::bigint[]) AS items(project_id)`, run, pq.Array(ids))
	if err != nil {
		return uuid.Nil, err
	}
	return run, tx.Commit()
}

func (p Postgres) Claim(ctx context.Context, run uuid.UUID, limit int) ([]ProjectTask, error) {
	rows, err := p.DB.QueryContext(ctx, `
		UPDATE sync.collection_run_results
		SET status='collecting', phase='checking', attempt_count=attempt_count+1, started_at=coalesce(started_at,NOW())
		WHERE (run_id,project_id) IN (
			SELECT r.run_id,r.project_id FROM sync.collection_run_results r
			JOIN sync.collection_runs c USING (run_id)
			WHERE r.run_id=$1 AND r.status='pending' AND c.status='running'
			    AND NOT EXISTS (SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=r.run_id AND p.project_id=r.project_id)
			ORDER BY r.project_id LIMIT $2 FOR UPDATE OF r SKIP LOCKED
		)
		RETURNING project_id`, run, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tasks []ProjectTask
	for rows.Next() {
		var task ProjectTask
		if err := rows.Scan(&task.ProjectID); err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

func (p Postgres) Statuses(ctx context.Context, run uuid.UUID, projects []int64) (map[int64]model.CollectionResultStatus, error) {
	rows, err := p.DB.QueryContext(ctx, `
		SELECT project_id,status FROM sync.collection_run_results
		WHERE run_id=$1 AND project_id=ANY($2::bigint[])`, run, pq.Array(projects))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	statuses := make(map[int64]model.CollectionResultStatus, len(projects))
	for rows.Next() {
		var project int64
		var status model.CollectionResultStatus
		if err := rows.Scan(&project, &status); err != nil {
			return nil, err
		}
		statuses[project] = status
	}
	return statuses, rows.Err()
}

func (p Postgres) Audit(ctx context.Context, a model.RequestAttempt) error {
	_, err := p.DB.ExecContext(ctx, `
		INSERT INTO sync.request_attempts (run_id,project_id,endpoint_kind,target_identifier,requested_at,
			first_byte_ms,duration_ms,http_status,response_bytes,retry_number,error_code,cache_status,succeeded)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`, a.RunID, a.ProjectID, a.EndpointKind, a.TargetIdentifier,
		a.RequestedAt, a.FirstByteMS, a.DurationMS, a.HTTPStatus, a.ResponseBytes, a.RetryNumber, a.ErrorCode, a.CacheStatus, a.Succeeded)
	return err
}

func (p Postgres) RecordThrottle(ctx context.Context, run uuid.UUID, event model.ControlEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = p.DB.ExecContext(ctx, `
		UPDATE sync.collection_runs
		SET throttle_count=throttle_count+1, control_events=control_events || jsonb_build_array($2::jsonb)
		WHERE run_id=$1`, run, string(data))
	return err
}

func (p Postgres) recordPause(ctx context.Context, run uuid.UUID, resumeAt time.Time) error {
	resumeAt = resumeAt.UTC()
	data, err := json.Marshal(model.ControlEvent{
		At: time.Now().UTC(), Action: model.ControlActionPause, Reason: "UPSTREAM_RETRY_AFTER", ResumeAt: &resumeAt,
	})
	if err != nil {
		return err
	}
	_, err = p.DB.ExecContext(ctx, `
		UPDATE sync.collection_runs
		SET pause_count=pause_count+1, control_events=control_events || jsonb_build_array($2::jsonb)
		WHERE run_id=$1`, run, string(data))
	return err
}

func (p Postgres) Finish(ctx context.Context, run uuid.UUID) (bool, error) {
	result, err := p.DB.ExecContext(ctx, `
		UPDATE sync.collection_runs SET status='succeeded',finished_at=$2
		WHERE run_id=$1 AND status='running' AND NOT EXISTS (
			SELECT 1 FROM sync.collection_run_results WHERE run_id=$1 AND status IN ('pending','collecting')
		)`, run, time.Now().UTC())
	if err != nil {
		return false, err
	}
	count, err := result.RowsAffected()
	return count == 1, err
}
