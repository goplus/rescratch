package scheduler

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// SiteConfig 是 Scheduler 存储层使用的站点配置参数，不依赖配置文件的 DTO。
type SiteConfig struct {
	SchedulingGroups     []SiteGroup             // 共享同一公平窗口
	ResourcePools        []SiteResourcePool      // 跨节点限制
	TaskTypes            map[string]SiteTaskType // 以完整版本名注册
	FairnessWindow       time.Duration           // 组间计费窗口
	DispatchDelayGuardMS int64                   // 派发安全余量
	EmergencyRatio       float64                 // 跨组插队的目标次数比例
	UrgentSlackMS        int64                   // 临期判断的剩余毫秒数
	EmergencyCredit      int64                   // 首次建库时的插队额度
	EmergencyCreditLimit int64                   // 可累计的插队额度上限
	Estimator            SiteEstimator           // 任务预测的平滑参数
}

type SiteGroup struct {
	TaskType       string         // 使用数据库站点接入时绑定的任务类型
	ID             string         // 稳定组名
	Name           string         // 省略时使用 ID
	Weight         int64          // 长期执行位时间份额权重
	MaxConcurrency int32          // 同组在途上限
	QueueCapacity  *int32         // 为空时不单独限制队列长度
	AgingAfter     *time.Duration // 省略时使用 60 秒
}

type SiteResourcePool struct {
	ID       string        // 资源池编号
	Name     string        // 省略时使用 ID
	Resource string        // 资源键
	Unit     string        // 计量单位
	Mode     string        // window、rate 或 concurrency
	ScopeID  string        // 限额范围
	Capacity int64         // 窗口总额、每秒速率或并发上限
	Window   time.Duration // 仅 window 使用
}

type SiteTaskType struct {
	ResourcePoolIDs   []string           // 绑定的共享池
	DefaultDurationMS *int64             // 可选的默认执行毫秒
	DefaultUsage      api.ResourceVector // 单个基准任务的累计用量
	AllowZeroCost     bool               // 是否允许显式零成本
}

type SiteEstimator struct {
	Alpha    float64 // 新样本权重
	RatioMin float64 // 实测与原估计比值下界
	RatioMax float64 // 比值上界
}

func (c SiteConfig) Validate() error {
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

func (p SiteResourcePool) validUnit() bool {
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
