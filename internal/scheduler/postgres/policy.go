package postgres

import (
	"context"
	"database/sql"
	"errors"
	"github.com/goplus/rescratch/internal/scheduler"
	"maps"
	"time"
)

func scoringCapacity(defaults scheduler.Estimate) scheduler.Estimate {
	usage := maps.Clone(defaults.Usage)
	maps.DeleteFunc(usage, func(_ string, n int64) bool { return n == 0 })
	return scheduler.Estimate{DurationMS: max(1, defaults.DurationMS), Usage: usage}
}

// PublishedPolicy 已废弃。新 Core 直接通过 PolicyFromConfig 从 YAML 加载策略。
func PublishedPolicy(_ context.Context, _ *sql.DB, _ time.Duration) (scheduler.Policy, error) {
	return scheduler.Policy{}, errors.New("scheduler policy must be loaded from configuration")
}
