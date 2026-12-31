package executor

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/scheduler"
)

// PostgresStore 复用采集库。不同节点共享数据库时，也只能领取、恢复和确认自己的派发。
type PostgresStore struct {
	DB         *sql.DB // 只需 sync 的权限
	ExecutorID string  // 稳定节点名，进程重启时保持不变
}

func (s *PostgresStore) available() bool {
	return s != nil && s.DB != nil && strings.TrimSpace(s.ExecutorID) != ""
}

func canonicalID(id string) bool {
	v, err := uuid.Parse(id)
	return err == nil && v != uuid.Nil && v.String() == id
}

func jsonParam(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	return string(raw)
}

// Begin 用派发编号作为本次采集的 run_id。并发插入由唯一索引仲裁，冲突后重新核对原身份。
func (s *PostgresStore) Begin(ctx context.Context, d api.Dispatch, now time.Time) (Run, bool, error) {
	if !s.available() {
		return Run{}, false, ErrStoreUnavailable
	}
	if validateDispatch(d) != nil || !canonicalID(d.DispatchID) || !canonicalID(d.TaskID) ||
		!canonicalID(d.AttemptID) || !canonicalID(d.LeaseID) || d.SessionID == "" || d.LeaseExpiresAt == nil {
		return Run{}, false, ErrInvalidDispatch
	}
	if !expired(now, d.Deadline, d.LeaseExpiresAt) {
		run := accepted(d, now)
		request, err := json.Marshal(d)
		if err != nil {
			return Run{}, false, ErrInvalidDispatch
		}
		snapshot, _ := json.Marshal(run)
		res, err := s.DB.ExecContext(ctx, `INSERT INTO sync.collection_runs
			(run_id,config_path,configured_project_count,status,started_at,requested_rps,worker_count,
			dispatch_id,task_id,attempt_id,executor_id,task_type,payload,input_digest,lease_id,lease_expires_at,
			checkpoint,checkpoint_version,report_sequence,dispatch_json,run_snapshot)
			VALUES ($1,'executor',1,'accepted',$2,0,1,$1,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,1,$13,$14)
			ON CONFLICT DO NOTHING`, d.DispatchID, now, d.TaskID, d.AttemptID, s.ExecutorID, d.TaskType,
			string(d.Payload), hex.EncodeToString(run.PayloadDigest[:]), d.LeaseID, d.LeaseExpiresAt,
			jsonParam(d.Checkpoint), d.CheckpointVersion, string(request), string(snapshot))
		if err != nil {
			return Run{}, false, err
		}
		if count, err := res.RowsAffected(); err != nil {
			return Run{}, false, err
		} else if count == 1 {
			return run, false, nil
		}
	}
	prev, found, err := s.Get(ctx, d.DispatchID)
	if err != nil {
		return Run{}, false, err
	}
	if !found && expired(now, d.Deadline, d.LeaseExpiresAt) {
		return Run{}, false, ErrDispatchExpired
	}
	if !found || !prev.matches(d) {
		return Run{}, false, ErrDispatchConflict
	}
	return prev, true, nil
}

const readRun = `SELECT dispatch_json,run_snapshot FROM sync.collection_runs WHERE executor_id=$1 AND dispatch_id=$2 AND status<>'rejected'`

func loadRun(row interface{ Scan(...any) error }) (Run, api.Dispatch, bool, error) {
	var raw, snapshot []byte
	if err := row.Scan(&raw, &snapshot); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return Run{}, api.Dispatch{}, false, nil
		}
		return Run{}, api.Dispatch{}, false, err
	}
	var d api.Dispatch
	var r Run
	if json.Unmarshal(raw, &d) != nil || json.Unmarshal(snapshot, &r) != nil || validateDispatch(d) != nil {
		return Run{}, api.Dispatch{}, false, ErrStoreUnavailable
	}
	r.PayloadDigest = payloadDigest(d.Payload)
	r.LeaseExpiresAt = d.LeaseExpiresAt
	r.Deadline = d.Deadline
	if !r.matches(d) {
		return Run{}, api.Dispatch{}, false, ErrStoreUnavailable
	}
	return r, d, true, nil
}

func (s *PostgresStore) Get(ctx context.Context, id string) (Run, bool, error) {
	if !s.available() {
		return Run{}, false, ErrStoreUnavailable
	}
	if !canonicalID(id) {
		return Run{}, false, nil
	}
	r, _, found, err := loadRun(s.DB.QueryRowContext(ctx, readRun, s.ExecutorID, id))
	return r, found, err
}

func (s *PostgresStore) FindResult(ctx context.Context, ref string) (Run, bool, error) {
	if !s.available() {
		return Run{}, false, ErrStoreUnavailable
	}
	if strings.TrimSpace(ref) == "" {
		return Run{}, false, nil
	}
	r, _, found, err := loadRun(s.DB.QueryRowContext(ctx, `SELECT dispatch_json,run_snapshot FROM sync.collection_runs
		WHERE executor_id=$1 AND dispatch_id IS NOT NULL AND result_ref=$2 AND finished_at IS NOT NULL
		ORDER BY finished_at DESC, dispatch_id DESC LIMIT 1`, s.ExecutorID, ref))
	return r, found, err
}

// Report 从进度或冻结的终态生成可重复发送的报告。业务收益留给发现侧计算。
func (r Run) Report() api.ExecutionReport {
	report := api.ExecutionReport{TaskID: r.TaskID, DispatchID: r.DispatchID, LeaseID: r.LeaseID, SessionID: r.SessionID,
		Sequence: r.Sequence, State: api.AttemptStatus(r.State), ActualUsage: r.Result.ActualUsage, DurationMS: r.Result.ActualDurationMS,
		Checkpoint: r.Checkpoint, CheckpointVersion: r.CheckpointVersion, ErrorCode: r.ErrorCode, ErrorMessage: r.Error}
	if r.State.terminal() {
		report.Result, report.ResultRef = r.Result.Facts, r.Result.ResultRef
		report.RetryAt = r.RetryAt
	}
	return report
}

// Update 行锁内检查序号并冻结终态及其报告，进程在任一写入点退出时不会丢掉待发报告。
func (s *PostgresStore) Update(ctx context.Context, next Run, expectedSequence int64) error {
	if !s.available() {
		return ErrStoreUnavailable
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	old, _, found, err := loadRun(tx.QueryRowContext(ctx, readRun+" FOR UPDATE", s.ExecutorID, next.DispatchID))
	if err != nil {
		return err
	}
	if !found {
		return ErrStaleRun
	}
	if err = checkUpdate(old, next, expectedSequence); err != nil {
		return err
	}
	status := string(next.State)
	if next.State == RunRunning {
		status = "executing"
	}
	snapshot, err := json.Marshal(next)
	if err != nil {
		return err
	}
	usage, _ := json.Marshal(next.Result.ActualUsage)
	var finished *time.Time
	var ref any
	raw, err := json.Marshal(next.Report())
	if err != nil {
		return err
	}
	// 进度报告也需要回报，用于给长任务续租。终态报告额外冻结完成时间和结果引用。

	if next.State.terminal() {
		finished = &next.UpdatedAt
		if strings.TrimSpace(next.Result.ResultRef) != "" {
			ref = next.Result.ResultRef
		}
	}
	_, err = tx.ExecContext(ctx, `UPDATE sync.collection_runs SET status=$2,finished_at=$3,run_snapshot=$4,
		checkpoint=$5,checkpoint_version=$6,actual_usage=COALESCE(NULLIF($7::jsonb,'null'::jsonb),'{}'),
		actual_duration_ms=$8,report_sequence=$9,report_payload=$10,report_status=$11,result_ref=$12,reported_at=NULL,report_retry_at=NULL,report_failures=0
		WHERE dispatch_id=$1`, next.DispatchID, status, finished, string(snapshot), jsonParam(next.Checkpoint), next.CheckpointVersion,
		string(usage), next.Result.ActualDurationMS, next.Sequence, string(raw), "pending", ref)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// PendingReports 领取时就安排下一次重试，响应丢失或 Core 断线也不会反复占住首批。
// 按上次应投递时间排序，让已等待的报告排在刚重试过的报告之前。
func (s *PostgresStore) PendingReports(ctx context.Context) ([]api.ExecutionReport, error) {
	return s.pendingReports(ctx, false)
}

// PendingPullReports 只发送主动领取的终态，重启后仍使用原租约会话。
func (s *PostgresStore) PendingPullReports(ctx context.Context) ([]api.ExecutionReport, error) {
	return s.pendingReports(ctx, true)
}

func (s *PostgresStore) pendingReports(ctx context.Context, pull bool) ([]api.ExecutionReport, error) {
	if !s.available() {
		return nil, ErrStoreUnavailable
	}
	rows, err := s.DB.QueryContext(ctx, `WITH batch AS (
 SELECT run_id FROM sync.collection_runs
 WHERE executor_id=$1 AND dispatch_id IS NOT NULL AND report_status IN ('pending','failed')
 AND (NOT $2 OR (status IN ('succeeded','failed','cancelled') AND report_payload->>'session_id' LIKE 'pull-%'))
 AND (report_retry_at IS NULL OR report_retry_at<=statement_timestamp())
 ORDER BY coalesce(report_retry_at,started_at),run_id LIMIT 128 FOR UPDATE SKIP LOCKED
 )
 UPDATE sync.collection_runs r SET report_retry_at=statement_timestamp()+
 least(30,1 << least(5,report_failures))*interval '1 second',
 report_failures=least(5,report_failures+1)
 FROM batch WHERE r.run_id=batch.run_id RETURNING r.dispatch_id,r.report_sequence,r.report_payload`, s.ExecutorID, pull)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]api.ExecutionReport, 0)
	var invalid []api.ExecutionReport
	for rows.Next() {
		var id string
		var seq int64
		var raw []byte
		var report api.ExecutionReport
		if err := rows.Scan(&id, &seq, &raw); err != nil {
			return nil, err
		}
		if json.Unmarshal(raw, &report) != nil || report.DispatchID != id || report.Sequence != seq || seq <= 0 {
			invalid = append(invalid, api.ExecutionReport{DispatchID: id, Sequence: seq})
			continue
		}
		out = append(out, report)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// 先释放读取连接，避免小连接池在隔离损坏记录时等待自己。
	for _, bad := range invalid {
		err := s.QuarantineReport(ctx, bad.DispatchID, bad.Sequence)
		slog.Error("报告内容损坏，尝试隔离", "dispatch_id", bad.DispatchID, "sequence", bad.Sequence, "error", err)
	}
	return out, nil
}

// QuarantineReport 只隔离当前节点的同序号报告，保留原始内容供人工核查。
func (s *PostgresStore) QuarantineReport(ctx context.Context, id string, sequence int64) error {
	if !s.available() {
		return ErrStoreUnavailable
	}
	if !canonicalID(id) || sequence < 0 {
		return ErrStaleRun
	}
	res, err := s.DB.ExecContext(ctx, `UPDATE sync.collection_runs SET report_status='quarantined',report_retry_at=NULL
 WHERE executor_id=$1 AND dispatch_id=$2 AND report_sequence=$3 AND report_status IN ('pending','failed','quarantined')`, s.ExecutorID, id, sequence)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return ErrStaleRun
	}
	return nil
}

// ConfirmReport 只确认 Core 已结算的同一序号报告，重复确认不改变首次时间。
func (s *PostgresStore) ConfirmReport(ctx context.Context, id string, sequence int64) error {
	if !s.available() {
		return ErrStoreUnavailable
	}
	if !canonicalID(id) || sequence <= 0 {
		return ErrStaleRun
	}
	res, err := s.DB.ExecContext(ctx, `UPDATE sync.collection_runs SET report_status='sent',report_retry_at=NULL,report_failures=0,
		reported_at=COALESCE(reported_at,clock_timestamp()) WHERE executor_id=$1 AND dispatch_id=$2
		AND report_sequence=$3 AND report_status IN ('sent','pending','failed')`, s.ExecutorID, id, sequence)
	if err != nil {
		return err
	}
	if count, err := res.RowsAffected(); err != nil {
		return err
	} else if count != 1 {
		return ErrStaleRun
	}
	return nil
}

// Fence 与 Begin 使用同一个唯一键，插入失败时必须再读已提交的赢家。
// 若先收到对账请求，之后任何迟到的原始请求都不会启动第二次采集。
func (s *PostgresStore) Fence(ctx context.Context, id, session string) (api.Disposition, error) {
	if !s.available() {
		return api.Unknown, ErrStoreUnavailable
	}
	if !canonicalID(id) || strings.TrimSpace(session) == "" {
		return api.Unknown, ErrInvalidDispatch
	}
	_, err := s.DB.ExecContext(ctx, `INSERT INTO sync.collection_runs
        (run_id,config_path,configured_project_count,status,started_at,finished_at,requested_rps,worker_count,dispatch_id,executor_id)
        VALUES ($1,'executor',1,'rejected',now(),now(),0,1,$1,$2) ON CONFLICT DO NOTHING`, id, s.ExecutorID)
	if err != nil {
		return api.Unknown, err
	}
	var status, original string
	err = s.DB.QueryRowContext(ctx, `SELECT status,COALESCE(dispatch_json->>'session_id','')
        FROM sync.collection_runs WHERE dispatch_id=$1 AND executor_id=$2`, id, s.ExecutorID).Scan(&status, &original)
	if errors.Is(err, sql.ErrNoRows) {
		return api.Unknown, ErrDispatchConflict
	}
	if err != nil {
		return api.Unknown, err
	}
	if status == "rejected" {
		return api.Rejected, nil
	}
	if original != session {
		return api.Unknown, ErrDispatchConflict
	}
	return api.Accepted, nil
}
