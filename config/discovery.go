package config

import (
	"errors"
	"fmt"
	"math"
	"net/url"
)

const discoveryMaxBatchSize int64 = 1_000_000

func validDiscoveryIDRange(low, high int64) bool {
	return low > 0 && high >= low && high != math.MaxInt64
}

type DiscoveryConfig struct {
	Database  Database          `yaml:"database"`  // 仅访问 discovery 的数据库连接配置
	Scheduler DiscoveryEndpoint `yaml:"scheduler"` // Scheduler 站点接口地址和访问令牌来源
	Executor  DiscoveryEndpoint `yaml:"executor"`  // 读取执行器逐项结果的私有地址
	Archive   DiscoveryEndpoint `yaml:"archive"`   // 查询归档状态、历史和素材引用的私有地址
	Discovery Discovery         `yaml:"discovery"` // 首扫范围、跟踪类型和冷启动参数
}

type DiscoveryEndpoint struct {
	URL      string `yaml:"url"`
	TokenEnv string `yaml:"token_env"`
}

// DiscoveryBatches 为各任务组独立设置每张派发单的业务项上限。
// 老配置未指定时，复扫沿用 batch_size，其他跟踪任务仍按单项派发。
type DiscoveryBatches struct {
	Rescan   int `yaml:"rescan"`
	Refresh  int `yaml:"refresh"`
	Comments int `yaml:"comments"`
	Archive  int `yaml:"archive"`
	Repair   int `yaml:"repair"`
}

type Discovery struct {
	Batches        DiscoveryBatches   `yaml:"batches"`
	Enabled        *bool              `yaml:"enabled"`          // 是否允许新领取和重提已确认未受理的原单，必须显式设置
	StartID        int64              `yaml:"start_id"`         // 扫描范围下界，包含该作品 ID
	EndID          int64              `yaml:"end_id"`           // 扫描范围上界，包含该作品 ID
	BatchSize      int64              `yaml:"batch_size"`       // 单批作品数上限，取值为 1 到 1,000,000
	TrackTaskTypes []string           `yaml:"track_task_types"` // 成功采集后需要继续跟踪的任务类型
	ColdStart      DiscoveryColdStart `yaml:"cold_start"`       // 历史样本不足时使用的初始估值参数
}

type DiscoveryColdStart struct {
	InitialHitRate float64 `yaml:"discovery"` // 首扫时作品可访问的概率
	Refresh        float64 `yaml:"refresh"`   // 元数据复访时发生变化的概率
	Rescan         float64 `yaml:"rescan"`    // 不可访问作品复扫时恢复公开的概率
	Archive        float64 `yaml:"archive"`   // 归档成功率初值
	Comments       struct {
		InitialMean     float64 `yaml:"initial_mean"`     // 首次采集每页预计新增的主评论数
		IncrementalMean float64 `yaml:"incremental_mean"` // 增量采集每页预计新增的主评论数
		SaveRate        float64 `yaml:"save_rate"`        // 主评论保存成功率
	} `yaml:"comments"` // 主评论首次和增量采集的估值参数
	Repair struct {
		Missing     float64 `yaml:"missing"`      // 素材缺失时的修复成功率
		BadHash     float64 `yaml:"bad_hash"`     // 内容校验不符时的修复成功率
		Lost        float64 `yaml:"lost"`         // 已保存文件丢失后的修复成功率
		Timeout     float64 `yaml:"timeout"`      // 上次请求超时后的修复成功率
		ServerError float64 `yaml:"server_error"` // 上次服务端报错后的修复成功率
	} `yaml:"repair"` // 按文件失败原因区分的修复成功率
}

func LoadDiscovery(path string) (DiscoveryConfig, error) {
	var cfg DiscoveryConfig
	cfg.Database = defaultDatabase("rescratch_discovery", "RESCRATCH_DISCOVERY_DATABASE_PASSWORD")
	cfg.Database.Name = "rescratch_discovery_test"
	cfg.Scheduler = DiscoveryEndpoint{URL: "http://127.0.0.1:8093", TokenEnv: "RESCRATCH_SCHEDULER_SITE_TOKEN"}
	cfg.Executor = DiscoveryEndpoint{URL: "http://127.0.0.1:8091", TokenEnv: "RESCRATCH_EXECUTOR_READ_TOKEN"}
	cfg.Archive = DiscoveryEndpoint{URL: "http://127.0.0.1:8092", TokenEnv: "RESCRATCH_READ_TOKEN"}
	c := &cfg.Discovery.ColdStart
	c.InitialHitRate = .2
	c.Refresh = .2
	c.Rescan = .01
	c.Archive = .8
	c.Comments.InitialMean = 10
	c.Comments.IncrementalMean = 2
	c.Comments.SaveRate = .9
	c.Repair.Missing = .05
	c.Repair.BadHash = .5
	c.Repair.Lost = .8
	c.Repair.Timeout = .7
	c.Repair.ServerError = .5
	if err := decode(path, &cfg); err != nil {
		return cfg, err
	}
	resolveDatabasePaths(path, &cfg.Database)
	return cfg, cfg.Validate()
}

func (c DiscoveryConfig) Validate() error {
	if err := c.Database.Validate(); err != nil {
		return err
	}
	for name, endpoint := range map[string]DiscoveryEndpoint{"scheduler": c.Scheduler, "executor": c.Executor, "archive": c.Archive} {
		u, err := url.Parse(endpoint.URL)
		localHTTP := err == nil && u.Scheme == "http" && (u.Hostname() == "localhost" || u.Hostname() == "127.0.0.1" || u.Hostname() == "::1")
		if err != nil || (u.Scheme != "https" && !localHTTP) || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return fmt.Errorf("%s.url requires an absolute HTTP or HTTPS URL", name)
		}
		if endpoint.TokenEnv == "" {
			return fmt.Errorf("%s.token_env must not be empty", name)
		}
	}
	p := c.Discovery
	if p.Enabled == nil {
		return errors.New("discovery.enabled is required")
	}
	if !validDiscoveryIDRange(p.StartID, p.EndID) {
		return errors.New("invalid discovery.start_id or discovery.end_id")
	}
	if p.BatchSize < 1 || p.BatchSize > discoveryMaxBatchSize {
		return fmt.Errorf("discovery.batch_size must be between 1 and %d", discoveryMaxBatchSize)
	}
	for name, b := range map[string]struct{ size, limit int }{
		"rescan": {p.Batches.Rescan, 10000}, "refresh": {p.Batches.Refresh, 5000},
		"comments": {p.Batches.Comments, 2000}, "archive": {p.Batches.Archive, 512}, "repair": {p.Batches.Repair, 256},
	} {
		if b.size < 0 || b.size > b.limit {
			return fmt.Errorf("discovery.batches.%s must be between 0 and %d", name, b.limit)
		}
	}
	seen := map[string]bool{}
	for _, task := range p.TrackTaskTypes {
		if seen[task] || (task != "scratch.project.metadata.v1" && task != "scratch.project.archive.v1" && task != "scratch.comments.page.v1") {
			return errors.New("invalid or duplicate discovery.track_task_types")
		}
		seen[task] = true
	}
	cold := p.ColdStart
	for _, v := range []struct {
		name       string
		value, max float64
	}{
		{
			"discovery",
			cold.InitialHitRate,
			1,
		}, {
			"refresh",
			cold.Refresh,
			1,
		}, {
			"rescan",
			cold.Rescan,
			1,
		}, {
			"archive",
			cold.Archive,
			1,
		},
		{
			"comments.initial_mean",
			cold.Comments.InitialMean,
			40,
		}, {
			"comments.incremental_mean",
			cold.Comments.IncrementalMean,
			40,
		}, {
			"comments.save_rate",
			cold.Comments.SaveRate,
			1,
		},
		{
			"repair.missing",
			cold.Repair.Missing,
			1,
		}, {
			"repair.bad_hash",
			cold.Repair.BadHash,
			1,
		}, {
			"repair.lost",
			cold.Repair.Lost,
			1,
		}, {
			"repair.timeout",
			cold.Repair.Timeout,
			1,
		}, {
			"repair.server_error",
			cold.Repair.ServerError,
			1,
		},
	} {
		if math.IsNaN(v.value) || math.IsInf(v.value, 0) || v.value < 0 || v.value > v.max {
			return fmt.Errorf("invalid discovery.cold_start.%s", v.name)
		}
	}
	return nil
}
