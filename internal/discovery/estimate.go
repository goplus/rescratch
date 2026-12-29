package discovery

import (
	"fmt"
	"math"
	"math/big"
	"slices"
	"time"
)

const ExecutionSave ExecutionMode = "save"

type ScanInput struct {
	History      *UsageHistory
	Follow       *FollowHistory // 非首扫组的历史统计
	Objects      Count          // 本单作品 ID 数
	Accessible   Count          // 历史批次中已确认可访问的作品数
	Inaccessible Count          // 历史批次中已确认不可访问的作品数
	BatchKeys    []WorkKey      // 选入命中率统计的原始批次工作键
	ColdStart    Probability    // 无确认结果时的默认命中率
	Mode         ExecutionMode  // 本单重新获取数据或仅补存
	Concurrency  Count          // 预计执行并发数，未知时为 0
	AsOf         time.Time      // 估值时点，决定样本可见范围
	Samples      []UsageSample  // 统计窗口内的历史任务用量及耗时
}

// UsageHistory 保存同一执行模式下的单位用量和同一规模档的耗时统计。
type UsageHistory struct {
	Tasks                    Count
	Download, Upload, Worker UsageStatistic
	Durations                map[Count]UsageStatistic // 按并发数分组
}

type UsageStatistic struct {
	Count Count
	Rate  *big.Rat // 每个对象的平均上传量、下载量中位数、工作时间中位数或整单耗时中位数
}

type UsageSample struct {
	Band        *int          // 复访或复扫的原单间隔档，首扫为空
	TaskID      TaskID        // Core 任务 ID，用于排除重复回执
	Objects     Count         // 该任务实际对应的对象数
	Mode        ExecutionMode // 该任务的获取或补存方式
	OccurredAt  time.Time     // 任务进入终态的时间，用于判断是否落在统计窗口
	AppliedAt   time.Time     // 发现侧应用回执的时间，晚于估值时点则排除
	Usage       Usage         // 各维度累计实测用量，缺测维度不参与统计
	Succeeded   bool          // 任务是否成功且没有未知或保存失败项，用于筛选耗时样本
	DurationMS  *Milliseconds // 成功尝试的执行毫秒数，缺测时为空
	Concurrency Count         // 执行并发数，只与相同并发数的任务比较
}

type ScanEstimate struct {
	Value      ExpectedValue // 预计发现的作品数，仅补存时为 0
	Usage      Usage         // 按本批规模估算的四维用量
	DurationMS *Milliseconds // 预计执行毫秒数，并发未知或样本不足时为空
	Snapshot   Estimate      // 随原单保存的估值依据
}

type MissingUsageError struct {
	Resource string // 缺少必要默认值的资源维度
}

func (e *MissingUsageError) Error() string { return "missing default usage: " + e.Resource }

func EstimateScan(in ScanInput, defaults UsageDefault) (ScanEstimate, error) {
	var out ScanEstimate
	if in.Objects <= 0 || in.Objects > MaxBatchSize || in.AsOf.IsZero() || in.Accessible < 0 || in.Inaccessible < 0 || math.IsNaN(float64(in.ColdStart)) || in.ColdStart < 0 || in.ColdStart > 1 || (in.Mode != ExecutionFetch && in.Mode != ExecutionSave) {
		return out, fmt.Errorf("invalid scan estimate input")
	}
	if err := defaults.Usage.Validate(); err != nil {
		return out, err
	}
	p, source := in.ColdStart, SourceColdStart
	if in.Accessible > 0 || in.Inaccessible > 0 {
		p = Probability(float64(in.Accessible) / (float64(in.Accessible) + float64(in.Inaccessible)))
		source = SourceHistory
	}
	out.Value = ExpectedValue(math.Round(float64(in.Objects) * float64(p)))
	group, scale, unit := GroupDiscovery, ValueScale(1), UnitIndex
	if in.Follow != nil {
		group, scale = in.Follow.Group, 1000
		if group != GroupRefresh && group != GroupRescan {
			return out, fmt.Errorf("invalid follow group")
		}
		p, out.Value, source = in.Follow.value(in.Objects, in.ColdStart)
	}
	if in.Mode == ExecutionSave || in.Follow != nil && in.Follow.Recovered {
		out.Value = 0
	}
	if group == GroupRefresh {
		unit = "changed_project"
	}
	if group == GroupRescan {
		unit = "reopened_project"
	}
	usage, duration, err := estimateResources(in, group, defaults)
	if err != nil {
		return out, err
	}
	out.Usage = usage.Values
	out.DurationMS = duration.MedianMS
	start := usage.WindowStart
	window := start
	formula := RuleVersion("discovery.v1")
	if group == GroupRescan {
		window = in.AsOf.Add(-90 * day)
		formula = "rescan.v1"
	}
	if group == GroupRefresh {
		formula = "refresh.v1"
	}
	if in.Follow != nil {
		in.Follow.RateWindowStart = window
	}
	out.Snapshot = Estimate{
		Formula: formula,
		Unit:    unit,
		Scale:   scale,
		AsOf:    in.AsOf,
		Inputs: ScanEstimateInputs{
			Follow:       in.Follow,
			Objects:      in.Objects,
			Accessible:   in.Accessible,
			Inaccessible: in.Inaccessible,
			HitRate:      p,
			Source:       source,
			WindowStart:  &start,
			WindowEnd:    &in.AsOf,
			Usage:        usage,
			BatchKeys:    slices.Clone(in.BatchKeys),
			Concurrency:  in.Concurrency,
			Duration:     duration,
		},
	}
	return out, nil
}

// DurationBucket 返回首扫和复扫耗时统计共用的对象规模档。
func DurationBucket(n Count) int {
	switch {
	case n <= 10:
		return 0
	case n <= 100:
		return 1
	case n <= 1000:
		return 2
	default:
		return 3
	}
}

func statistic(values []*big.Rat, mean bool) *big.Rat {
	if mean {
		total := new(big.Rat)
		for _, v := range values {
			total.Add(total, v)
		}
		return total.Quo(total, big.NewRat(int64(len(values)), 1))
	}
	slices.SortFunc(values, func(a, b *big.Rat) int { return a.Cmp(b) })
	middle := len(values) / 2
	if len(values)%2 != 0 {
		return new(big.Rat).Set(values[middle])
	}
	return new(big.Rat).Quo(new(big.Rat).Add(values[middle-1], values[middle]), big.NewRat(2, 1))
}

func ceilCount(value *big.Rat) (int64, error) {
	q, r := new(big.Int), new(big.Int)
	q.QuoRem(value.Num(), value.Denom(), r)
	if r.Sign() > 0 {
		q.Add(q, big.NewInt(1))
	}
	if !q.IsInt64() || q.Sign() < 0 {
		return 0, fmt.Errorf("estimated usage exceeds int64")
	}
	return q.Int64(), nil
}

func estimateResources(in ScanInput, group Group, defaults UsageDefault) (UsageEstimate, DurationBasis, error) {
	var out ScanEstimate
	task, _ := group.TaskType()
	start := in.AsOf.Add(-30 * 24 * time.Hour)
	usage := UsageEstimate{
		Formula:        "usage.v1",
		Group:          group,
		Scenario:       ScenarioInitial,
		ExecutionMode:  in.Mode,
		Objects:        in.Objects,
		WindowStart:    start,
		WindowEnd:      in.AsOf,
		MinimumSamples: 20,
	}
	switch group {
	case GroupRefresh:
		usage.Scenario = "refresh"
	case GroupRescan:
		usage.Scenario = "rescan"
	}
	requests := RequestCount(in.Objects)
	perID := RequestCount(1)
	if in.Mode == ExecutionSave {
		requests, perID = 0, 0
	}
	out.Usage.HTTPRequests = &requests
	usage.RequestsPerID = &perID
	basis := BasisPlanCount
	usage.HTTPRequests = &UsageBasis{Basis: &basis}
	if group == GroupArchive && in.Mode == ExecutionFetch {
		if defaults.Usage.HTTPRequests == nil {
			return usage, DurationBasis{}, &MissingUsageError{"http_requests"}
		}
		src := SourceDefault
		usage.HTTPRequests = &UsageBasis{Source: &src}
		usage.RequestsPerID = nil
		out.Usage.HTTPRequests = defaults.Usage.HTTPRequests
	}
	if in.History != nil && len(in.Samples) > 0 {
		return usage, DurationBasis{}, fmt.Errorf("ambiguous usage history")
	}
	seen := make(map[TaskID]bool)
	var samples []UsageSample
	for _, s := range in.Samples {
		if s.TaskID == "" || seen[s.TaskID] || s.Objects <= 0 || s.Mode != in.Mode || s.OccurredAt.Before(start) || !s.OccurredAt.Before(in.AsOf) || s.AppliedAt.IsZero() || s.AppliedAt.After(in.AsOf) {
			continue
		}
		if err := s.Usage.Validate(); err != nil {
			return usage, DurationBasis{}, err
		}
		seen[s.TaskID] = true
		samples = append(samples, s)
	}
	usedDefault := group == GroupArchive && in.Mode == ExecutionFetch
	for _, dimension := range []struct {
		name    string
		value   func(Usage) *int64
		mean    bool
		history func(*UsageHistory) UsageStatistic
	}{
		{
			"download_bytes",
			func(u Usage) *int64 { return (*int64)(u.DownloadBytes) },
			group == GroupArchive || group == GroupRepair, func(h *UsageHistory) UsageStatistic { return h.Download },
		},
		{
			"upload_bytes",
			func(u Usage) *int64 { return (*int64)(u.UploadBytes) },
			true, func(h *UsageHistory) UsageStatistic { return h.Upload },
		},
		{
			"worker_ms",
			func(u Usage) *int64 { return (*int64)(u.WorkerMS) },
			false, func(h *UsageHistory) UsageStatistic { return h.Worker },
		},
	} {
		if dimension.name == "download_bytes" && in.Mode == ExecutionSave {
			zero := ByteCount(0)
			out.Usage.DownloadBytes = &zero
			usage.DownloadBytes = &UsageBasis{Basis: &basis}
			continue
		}
		var values []*big.Rat
		for _, s := range samples {
			if in.Follow != nil && dimension.name != "upload_bytes" && (s.Band == nil || *s.Band != in.Follow.Band) {
				continue
			}
			if n := dimension.value(s.Usage); n != nil {
				values = append(values, big.NewRat(*n, int64(s.Objects)))
			}
		}
		src := SourceHistory
		var rate *big.Rat
		count := Count(len(values))
		if in.History != nil {
			stat := dimension.history(in.History)
			count, rate = stat.Count, stat.Rate
		} else if count >= usage.MinimumSamples {
			rate = statistic(values, dimension.mean)
		}
		if count >= usage.MinimumSamples {
			if rate == nil || rate.Sign() < 0 {
				return usage, DurationBasis{}, fmt.Errorf("invalid %s history", dimension.name)
			}
		} else {
			src = SourceDefault
			n := dimension.value(defaults.Usage)
			if n == nil || defaults.Version == "" || defaults.TaskType != task || defaults.BaseObjects != 1 {
				return usage, DurationBasis{}, &MissingUsageError{dimension.name}
			}
			rate = big.NewRat(*n, int64(defaults.BaseObjects))
			usedDefault = true
		}
		amount, err := ceilCount(new(big.Rat).Mul(rate, big.NewRat(int64(in.Objects), 1)))
		if err != nil {
			return usage, DurationBasis{}, err
		}
		b := &UsageBasis{
			Source:      &src,
			SampleCount: count,
		}
		switch dimension.name {
		case "download_bytes":
			out.Usage.DownloadBytes = (*ByteCount)(&amount)
			usage.DownloadBytes = b
		case "upload_bytes":
			out.Usage.UploadBytes = (*ByteCount)(&amount)
			usage.UploadBytes = b
		case "worker_ms":
			out.Usage.WorkerMS = (*Milliseconds)(&amount)
			usage.WorkerMS = b
		}
	}
	duration := DurationBasis{
		WindowStart: start,
		WindowEnd:   in.AsOf,
		TaskType:    task,
		Group:       group,
		Mode:        in.Mode,
		Objects:     in.Objects,
	}
	if group == GroupDiscovery || group == GroupRescan {
		bucket := DurationBucket(in.Objects)
		duration.Bucket = &bucket
		if in.Concurrency > 0 {
			duration.Concurrency = &in.Concurrency
		} else {
			duration.Omitted = "unknown_concurrency"
		}
	}
	var durations []*big.Rat
	for _, s := range samples {
		if !s.Succeeded || s.DurationMS == nil || *s.DurationMS <= 0 {
			continue
		}
		if duration.Bucket != nil && (duration.Concurrency == nil || s.Concurrency != in.Concurrency || DurationBucket(s.Objects) != *duration.Bucket) {
			continue
		}
		durations = append(durations, big.NewRat(int64(*s.DurationMS), 1))
	}
	duration.Samples = Count(len(durations))
	var median *big.Rat
	if in.History != nil {
		workers := in.Concurrency
		if group == GroupRefresh {
			workers = 0
		}
		stat := in.History.Durations[workers]
		duration.Samples, median = stat.Count, stat.Rate
	} else if duration.Samples >= usage.MinimumSamples {
		median = statistic(durations, false)
	}
	if duration.Samples >= usage.MinimumSamples {
		if median == nil || median.Sign() <= 0 {
			return usage, DurationBasis{}, fmt.Errorf("invalid duration history")
		}
		n, err := ceilCount(median)
		if err != nil {
			return usage, DurationBasis{}, err
		}
		out.DurationMS = (*Milliseconds)(&n)
		duration.MedianMS = out.DurationMS
	} else if duration.Omitted == "" {
		duration.Omitted = "insufficient_samples"
	}
	if usedDefault {
		snapshot := defaults
		snapshot.Multiplier = in.Objects
		usage.DefaultConfig = &snapshot
	}
	usage.Values = out.Usage
	return usage, duration, nil
}
