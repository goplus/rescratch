package config

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	executorapi "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
)

// SchedulerConfig 只提供初始策略。用量、额度和心跳均由数据库保存。
type SchedulerConfig struct {
	Executors            []ExecutorEndpoint  `yaml:"executors"`               // 可选的执行器节点
	SchedulingGroups     []SchedulingGroup   `yaml:"scheduling_groups"`       // 共享同一公平窗口
	ResourcePools        []ResourcePool      `yaml:"resource_pools"`          // 跨节点限制
	TaskTypes            map[string]TaskType `yaml:"task_types"`              // 以完整版本名注册
	FairnessWindow       time.Duration       `yaml:"fairness_window"`         // 组间计费窗口
	DispatchDelayGuardMS int64               `yaml:"dispatch_delay_guard_ms"` // 派发安全余量
	EmergencyRatio       float64             `yaml:"emergency_ratio"`         // 跨组插队的目标次数比例
	UrgentSlackMS        int64               `yaml:"urgent_slack_ms"`         // 临期判断的剩余毫秒数
	EmergencyCredit      int64               `yaml:"emergency_credit"`        // 首次建库时的插队额度
	EmergencyCreditLimit int64               `yaml:"emergency_credit_limit"`  // 可累计的插队额度上限
	Estimator            Estimator           `yaml:"estimator"`               // 任务预测的平滑参数
	ReadyQueue           ReadyQueueConfig    `yaml:"ready_queue"`             // Executor Pull 热路径队列
}

type ReadyQueueConfig struct {
	Enabled         bool `yaml:"enabled"`
	LowWatermark    int  `yaml:"low_watermark"`
	TargetWatermark int  `yaml:"target_watermark"`
	BatchSize       int  `yaml:"batch_size"`
	MaxSize         int  `yaml:"max_size"`
}

// ExecutorEndpoint 描述一个由同一 Scheduler 管理的执行器节点。
type ExecutorEndpoint struct {
	ID       string `yaml:"id"`
	Endpoint string `yaml:"endpoint"`
	TokenEnv string `yaml:"token_env"`
}

type SchedulingGroup struct {
	TaskType       string         `yaml:"task_type"`       // 使用数据库站点接入时绑定的任务类型
	ID             string         `yaml:"id"`              // 稳定组名
	Name           string         `yaml:"name"`            // 省略时使用 ID
	Weight         int64          `yaml:"weight"`          // 长期执行位时间份额权重
	MaxConcurrency int32          `yaml:"max_concurrency"` // 同组在途上限
	QueueCapacity  *int32         `yaml:"queue_capacity"`  // 为空时不单独限制队列长度
	AgingAfter     *time.Duration `yaml:"aging_after"`     // 省略时使用 60 秒
}

type ResourcePool struct {
	ID       string        `yaml:"id"`       // 资源池编号
	Name     string        `yaml:"name"`     // 省略时使用 ID
	Resource string        `yaml:"resource"` // 资源键
	Unit     string        `yaml:"unit"`     // 计量单位
	Mode     string        `yaml:"mode"`     // window、rate 或 concurrency
	ScopeID  string        `yaml:"scope_id"` // 限额范围
	Capacity int64         `yaml:"capacity"` // 窗口总额、每秒速率或并发上限
	Window   time.Duration `yaml:"window"`   // 仅 window 使用
}

type TaskType struct {
	ResourcePoolIDs   []string           `yaml:"resource_pool_ids"`   // 绑定的共享池
	DefaultDurationMS *int64             `yaml:"default_duration_ms"` // 可选的默认执行毫秒
	DefaultUsage      api.ResourceVector `yaml:"default_usage"`       // 单个基准任务的累计用量
	AllowZeroCost     bool               `yaml:"allow_zero_cost"`     // 是否允许显式零成本
}

type Estimator struct {
	Alpha    float64 `yaml:"alpha"`     // 新样本权重
	RatioMin float64 `yaml:"ratio_min"` // 实测与原估计比值下界
	RatioMax float64 `yaml:"ratio_max"` // 比值上界
}

// yaml.v3 会把小数截断为整数，必须在解码前校验预算和并发数。
func schedulerInteger(path []string) bool {
	switch len(path) {
	case 2:
		switch path[1] {
		case "dispatch_delay_guard_ms", "urgent_slack_ms", "emergency_credit", "emergency_credit_limit":
			return true
		}
	case 4:
		switch path[1] {
		case "scheduling_groups":
			return path[3] == "weight" || path[3] == "max_concurrency" || path[3] == "queue_capacity"
		case "resource_pools":
			return path[3] == "capacity"
		case "task_types":
			return path[3] == "default_duration_ms"
		}
	case 5:
		return path[1] == "task_types" && path[3] == "default_usage"
	}
	return false
}

type schedulerDocument struct {
	Scheduler SchedulerConfig `yaml:"scheduler"` // 调度配置根节点
}

func LoadScheduler(path string) (SchedulerConfig, error) {
	var doc schedulerDocument
	doc.Scheduler = SchedulerConfig{
		FairnessWindow:       24 * time.Hour,
		EmergencyRatio:       0.05,
		UrgentSlackMS:        5000,
		EmergencyCredit:      1,
		EmergencyCreditLimit: 19,
		Estimator: Estimator{
			Alpha:    0.2,
			RatioMin: 0.25,
			RatioMax: 4,
		},
		ReadyQueue: ReadyQueueConfig{Enabled: false, LowWatermark: 2000, TargetWatermark: 5000, BatchSize: 256, MaxSize: 10000},
	}
	if err := decode(path, &doc); err != nil {
		return SchedulerConfig{}, err
	}
	for i := range doc.Scheduler.SchedulingGroups {
		g := &doc.Scheduler.SchedulingGroups[i]
		if g.Name == "" {
			g.Name = g.ID
		}
		if g.AgingAfter == nil {
			d := time.Minute
			g.AgingAfter = &d
		}
	}
	for i := range doc.Scheduler.ResourcePools {
		p := &doc.Scheduler.ResourcePools[i]
		if p.Name == "" {
			p.Name = p.ID
		}
	}
	if err := doc.Scheduler.Validate(); err != nil {
		return SchedulerConfig{}, err
	}
	for i := range doc.Scheduler.Executors {
		e := &doc.Scheduler.Executors[i]
		e.Endpoint, _ = executorOrigin(e.Endpoint) // Validate 已校验地址。
	}
	return doc.Scheduler, nil
}

func executorOrigin(raw string) (string, error) {
	u, err := executorapi.ServiceURL(strings.TrimSpace(raw))
	if err != nil {
		return "", err
	}
	return u.Scheme + "://" + u.Host, nil
}

func (c SchedulerConfig) Validate() error {
	endpoints := make(map[string]bool)
	ids := make(map[string]bool)
	for i, e := range c.Executors {
		if strings.TrimSpace(e.ID) == "" || strings.TrimSpace(e.Endpoint) == "" || strings.TrimSpace(e.TokenEnv) == "" || ids[e.ID] {
			return fmt.Errorf("invalid scheduler.executors[%d]", i)
		}
		normalized, err := executorOrigin(e.Endpoint)
		if err != nil {
			return fmt.Errorf("invalid scheduler.executors[%d] endpoint", i)
		}
		key := strings.ToLower(normalized)
		if endpoints[key] {
			return fmt.Errorf("duplicate scheduler executor endpoint %q", normalized)
		}
		endpoints[key] = true
		ids[e.ID] = true
	}
	if c.ReadyQueue.LowWatermark < 0 || c.ReadyQueue.TargetWatermark < c.ReadyQueue.LowWatermark || c.ReadyQueue.BatchSize < 1 || c.ReadyQueue.MaxSize < c.ReadyQueue.TargetWatermark {
		return errors.New("invalid scheduler ready queue configuration")
	}
	if c.FairnessWindow <= 0 || c.FairnessWindow%time.Millisecond != 0 || c.DispatchDelayGuardMS < 0 ||
		c.UrgentSlackMS < 0 || c.EmergencyCredit < 0 || c.EmergencyCredit > c.EmergencyCreditLimit ||
		!(c.EmergencyRatio >= 0 && c.EmergencyRatio < 1) {
		return errors.New("invalid scheduler timing or emergency ratio")
	}
	e := c.Estimator
	if !(e.Alpha > 0 && e.Alpha <= 1 && e.RatioMin > 0 && e.RatioMin <= 1 && e.RatioMax >= 1 && e.RatioMax <= math.MaxFloat64) {
		return errors.New("invalid scheduler estimator bounds")
	}
	if len(c.SchedulingGroups) == 0 {
		return errors.New("scheduler requires scheduling_groups")
	}
	groups := make(map[string]bool)
	for i, g := range c.SchedulingGroups {
		if strings.TrimSpace(g.ID) == "" || groups[g.ID] || g.Weight <= 0 || g.MaxConcurrency <= 0 ||
			(g.QueueCapacity != nil && *g.QueueCapacity <= 0) || g.AgingAfter == nil || *g.AgingAfter < 0 || *g.AgingAfter%time.Millisecond != 0 {
			return fmt.Errorf("invalid scheduler.scheduling_groups[%d]", i)
		}
		if g.TaskType != "" {
			if _, ok := c.TaskTypes[g.TaskType]; !ok {
				return fmt.Errorf("unknown task type %q for group %s", g.TaskType, g.ID)
			}
		}
		groups[g.ID] = true
	}
	pools := make(map[string]bool)
	for i, p := range c.ResourcePools {
		if strings.TrimSpace(p.ID) == "" || pools[p.ID] || strings.TrimSpace(p.ScopeID) == "" || p.Capacity <= 0 || !p.validUnit() {
			return fmt.Errorf("invalid scheduler.resource_pools[%d]", i)
		}
		pools[p.ID] = true
	}
	for id, t := range c.TaskTypes {
		if strings.TrimSpace(id) == "" || (t.DefaultDurationMS != nil && *t.DefaultDurationMS <= 0) || t.DefaultUsage.Validate() != nil {
			return errors.New("invalid scheduler.task_types entry")
		}
		bound := make(map[string]bool)
		for _, pool := range t.ResourcePoolIDs {
			if !pools[pool] || bound[pool] {
				return errors.New("unknown or duplicate task resource pool")
			}
			bound[pool] = true
		}
	}
	return nil
}

func (p ResourcePool) validUnit() bool {
	switch p.Mode {
	case "rate":
		return p.Window == 0 && p.Resource == "http_rps" && p.Unit == "request_per_second"
	case "concurrency":
		return p.Window == 0 && strings.TrimSpace(p.Resource) != "" && p.Unit == "task"
	case "window":
		if p.Window <= 0 || p.Window%time.Millisecond != 0 {
			return false
		}
		switch p.Resource {
		case api.HTTPRequests:
			return p.Unit == "request"
		case api.DownloadBytes, api.UploadBytes:
			return p.Unit == "byte"
		case api.WorkerMS:
			return p.Unit == "ms"
		}
	}
	return false
}
