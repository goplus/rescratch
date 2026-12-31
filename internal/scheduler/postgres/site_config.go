package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

// ApplySiteConfig 仅校验配置。调度策略由进程内 YAML 持有，紧凑库不再把策略复制到数据库。
func ApplySiteConfig(_ context.Context, db *sql.DB, c scheduler.SiteConfig) error {
	if err := c.Validate(); err != nil {
		return err
	}
	return rememberPolicy(db, c)
}

type configuredSite struct{ *site }

func OpenSite(_ context.Context, db *sql.DB, submitter, subscription string) (api.ConfiguredSite, error) {
	s, err := newSite(db, nil, submitter, subscription)
	if err != nil {
		return nil, err
	}
	if p, ok := configuredPolicies.Load(db); ok {
		policy := p.(scheduler.Policy)
		s.policy = &policy
	}
	return &configuredSite{s}, nil
}

func (s *configuredSite) GetUsageDefaults(_ context.Context, task string) (api.UsageDefaults, error) {
	if s.policy == nil {
		return api.UsageDefaults{}, fmt.Errorf("%w: %s", scheduler.ErrUnknownTaskType, task)
	}
	t, ok := s.policy.Types[task]
	if !ok {
		return api.UsageDefaults{}, fmt.Errorf("%w: %s", scheduler.ErrUnknownTaskType, task)
	}
	return api.UsageDefaults{Version: "scheduler:config", BaseObjects: 1, Usage: t.Defaults.Usage}, nil
}

// 保留给旧调用方的兼容校验，紧凑库不再从数据库读取调度组和任务类型。
func readSubmissionPolicy(_ context.Context, _ interface{}, _ api.TaskSpec) (*scheduler.Policy, error) {
	return nil, scheduler.ErrUnknownTaskType
}

var _ = json.Valid
