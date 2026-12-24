package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"time"

	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

// PublishedPolicy 在启动时读取已发布的组与类型绑定，避免把示例配置重新写回生产库。
// 使用与提交端相同的单对象基准作为组内评分分母。余额、权重和开关由每轮调度重新读取。
func PublishedPolicy(ctx context.Context, db *sql.DB, heartbeat, lease time.Duration) (scheduler.Policy, error) {
	p := scheduler.Policy{HeartbeatTTL: heartbeat, LeaseTTL: lease, Types: map[string]scheduler.TypePolicy{}, Capacities: map[string]scheduler.Estimate{}}
	rows, err := db.QueryContext(ctx, `SELECT g.id,t.id,coalesce(t.default_duration_ms,0),t.default_usage,t.resource_pool_ids,t.allow_zero_cost
        FROM scheduler.scheduling_groups g JOIN scheduler.task_types t ON t.id=g.task_type`)
	if err != nil {
		return p, err
	}
	defer rows.Close()
	for rows.Next() {
		var group, kind string
		var profile scheduler.TypePolicy
		var raw []byte
		if err = rows.Scan(&group, &kind, &profile.Defaults.DurationMS, &raw, pq.Array(&profile.ResourcePoolIDs), &profile.AllowZeroCost); err != nil {
			return p, err
		}
		if err = json.Unmarshal(raw, &profile.Defaults.Usage); err != nil {
			return p, err
		}
		p.Types[kind] = profile
		p.Capacities[group] = scoringCapacity(profile.Defaults)
	}
	if err = rows.Err(); err != nil {
		return p, err
	}
	if len(p.Types) == 0 {
		return p, errors.New("no published scheduler task types")
	}
	return p, nil
}

func scoringCapacity(defaults scheduler.Estimate) scheduler.Estimate {
	usage := maps.Clone(defaults.Usage)
	maps.DeleteFunc(usage, func(_ string, n int64) bool { return n == 0 })
	return scheduler.Estimate{DurationMS: max(1, defaults.DurationMS), Usage: usage}
}
