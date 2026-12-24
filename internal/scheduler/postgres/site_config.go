package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

// ApplySiteConfig 由 Core 管理入口显式执行。更新列出的组和类型，不重置窗口、占用或额度。
func ApplySiteConfig(ctx context.Context, db *sql.DB, c config.SchedulerConfig) error {
	if err := c.Validate(); err != nil {
		return err
	}
	for _, g := range c.SchedulingGroups {
		if g.TaskType == "" {
			return fmt.Errorf("missing task_type for scheduler group %s", g.ID)
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = bootstrap(ctx, tx, c); err != nil {
		return err
	}
	for kind, t := range c.TaskTypes {
		usage := t.DefaultUsage
		if usage == nil {
			usage = api.ResourceVector{}
		}
		raw, err := json.Marshal(usage)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO scheduler.task_types AS t
 (id,default_duration_ms,default_usage,resource_pool_ids,allow_zero_cost)
 VALUES ($1,$2,$3,coalesce($4::text[],'{}'),$5)
 ON CONFLICT(id) DO UPDATE SET default_duration_ms=excluded.default_duration_ms,
 default_usage=excluded.default_usage,resource_pool_ids=excluded.resource_pool_ids,
 allow_zero_cost=excluded.allow_zero_cost,revision=t.revision+1
 WHERE (t.default_duration_ms,t.default_usage,t.resource_pool_ids,t.allow_zero_cost)
 IS DISTINCT FROM (excluded.default_duration_ms,excluded.default_usage,excluded.resource_pool_ids,excluded.allow_zero_cost)`,
			kind, t.DefaultDurationMS, string(raw), pq.Array(t.ResourcePoolIDs), t.AllowZeroCost)
		if err != nil {
			return err
		}
	}
	for _, g := range c.SchedulingGroups {
		_, err = tx.ExecContext(ctx, `UPDATE scheduler.scheduling_groups SET task_type=$2,weight=$3,max_concurrency=$4,
 queue_capacity=$5,aging_after_ms=$6,name=$7,updated_at=now() WHERE id=$1
 AND (task_type,weight,max_concurrency,queue_capacity,aging_after_ms,name)
 IS DISTINCT FROM ($2,$3,$4,$5,$6,$7)`,
			g.ID, g.TaskType, g.Weight, g.MaxConcurrency, g.QueueCapacity, g.AgingAfter.Milliseconds(), g.Name)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

type configuredSite struct{ *site }

// OpenSite 连接已配置的 Core，不初始化策略或创建派发队列。
func OpenSite(ctx context.Context, db *sql.DB, submitter, subscription string) (api.ConfiguredSite, error) {
	s, err := newSite(db, nil, submitter, subscription)
	if err != nil {
		return nil, err
	}
	var missingGroup, missingTask string
	err = db.QueryRowContext(ctx, `
SELECT required.group_id, required.task_type
FROM (VALUES
    ('scratch-discovery', 'scratch.project.metadata.v1'),
    ('scratch-refresh', 'scratch.project.metadata.v1'),
    ('scratch-rescan', 'scratch.project.metadata.v1'),
    ('scratch-archive', 'scratch.project.archive.v1'),
    ('scratch-comments', 'scratch.comments.page.v1'),
    ('scratch-repair', 'scratch.asset.repair.v1')
) AS required(group_id, task_type)
LEFT JOIN scheduler.scheduling_groups g
    ON g.id = required.group_id AND g.enabled AND g.task_type = required.task_type
LEFT JOIN scheduler.task_types t ON t.id = required.task_type
WHERE g.id IS NULL OR t.id IS NULL
LIMIT 1`).Scan(&missingGroup, &missingTask)
	if errors.Is(err, sql.ErrNoRows) {
		return &configuredSite{s}, nil
	}
	if err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("scheduler is not configured: required group %s must be enabled and bound to %s", missingGroup, missingTask)
}

func (s *configuredSite) GetUsageDefaults(ctx context.Context, task string) (api.UsageDefaults, error) {
	var raw []byte
	var revision int64
	err := s.db.QueryRowContext(ctx, `SELECT revision,default_usage FROM scheduler.task_types WHERE id=$1`, task).Scan(&revision, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return api.UsageDefaults{}, fmt.Errorf("%w: %s", scheduler.ErrUnknownTaskType, task)
	}
	if err != nil {
		return api.UsageDefaults{}, err
	}
	v := api.UsageDefaults{Version: fmt.Sprintf("scheduler:%s:%d", task, revision), BaseObjects: 1}
	if err = json.Unmarshal(raw, &v.Usage); err != nil {
		return api.UsageDefaults{}, err
	}
	return v, nil
}

// 只对新单校验当前绑定，已受理的工作键按原单返回。读取失败不能转成永久拒绝。
func readSubmissionPolicy(ctx context.Context, tx *sql.Tx, spec api.TaskSpec) (*scheduler.Policy, error) {
	var profile scheduler.TypePolicy
	var raw []byte
	err := tx.QueryRowContext(ctx, `SELECT coalesce(t.default_duration_ms,0),t.default_usage,t.allow_zero_cost
 FROM scheduler.scheduling_groups g JOIN scheduler.task_types t ON g.task_type=t.id
 WHERE g.id=$1 AND t.id=$2`, spec.Group, spec.TaskType).Scan(&profile.Defaults.DurationMS, &raw, &profile.AllowZeroCost)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &api.PermanentRejectError{Code: "INVALID_TASK", Cause: scheduler.ErrUnknownTaskType}
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(raw, &profile.Defaults.Usage); err != nil {
		return nil, err
	}
	// 站点只校验受理成本，零用量不能作为评分分母。
	capacity := scheduler.Estimate{DurationMS: max(1, profile.Defaults.DurationMS), Usage: maps.Clone(profile.Defaults.Usage)}
	maps.DeleteFunc(capacity.Usage, func(_ string, n int64) bool { return n == 0 })
	return &scheduler.Policy{Types: map[string]scheduler.TypePolicy{spec.TaskType: profile}, Capacities: map[string]scheduler.Estimate{spec.Group: capacity}}, nil
}
