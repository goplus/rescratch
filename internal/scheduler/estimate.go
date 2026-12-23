package scheduler

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"math/bits"
	"slices"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// Estimate 也用作同组、同窗口的固定参考容量。容量中 DurationMS 表示内部 slot_ms，零表示不计此项。
type Estimate struct {
	DurationMS int64              // 一个执行位上的墙钟毫秒
	Usage      api.ResourceVector // 外部累计资源，缺键表示未知
}

type TypePolicy struct {
	ResourcePoolIDs []string // 需要同时满足的共享池
	Defaults        Estimate // 同类历史不足时使用
	AllowZeroCost   bool     // 允许显式零成本进入普通层
}

// Forecast 由调用方按类型和规模匹配。修正系数只作用一次，不改写提交值。
type Forecast struct {
	History        Estimate           // 同类任务的基准估计
	DurationFactor float64            // 耗时校准系数，零值表示尚未校准
	UsageFactors   map[string]float64 // 各累计资源的校准系数
}

const maxMillis = math.MaxInt64 / int64(time.Millisecond)

func (e Estimate) validate() error {
	if e.DurationMS < 0 || e.DurationMS > maxMillis {
		return errors.New("invalid duration estimate")
	}
	return e.Usage.Validate()
}

// 按最近整数取整。明确的正用量经校准后至少为一，不能退化成免费任务。
func adjusted(n int64, factor float64) (int64, error) {
	if factor == 1 {
		return n, nil
	}
	if !(factor > 0) || math.IsInf(factor, 1) {
		return 0, errors.New("invalid calibration factor")
	}
	x := math.Round(float64(n) * factor)
	if x >= 1<<63 {
		return 0, errors.New("calibrated usage overflow")
	}
	if n > 0 && x < 1 {
		return 1, nil
	}
	return int64(x), nil
}

func effective(spec api.TaskSpec, defaults Estimate, f Forecast) (Estimate, error) {
	if err := f.History.validate(); err != nil {
		return Estimate{}, err
	}
	duration := defaults.DurationMS
	if f.History.DurationMS > 0 {
		duration = f.History.DurationMS
	}
	if spec.EstimatedDurationMS != nil {
		duration = *spec.EstimatedDurationMS
		if duration <= 0 {
			return Estimate{}, errors.New("invalid estimated duration")
		}
	}
	if f.DurationFactor != 0 {
		var err error
		duration, err = adjusted(duration, f.DurationFactor)
		if err != nil {
			return Estimate{}, err
		}
	}
	e := Estimate{DurationMS: duration, Usage: make(api.ResourceVector)}
	maps.Copy(e.Usage, defaults.Usage)
	maps.Copy(e.Usage, f.History.Usage)
	maps.Copy(e.Usage, spec.EstimatedUsage)
	if err := e.validate(); err != nil {
		return Estimate{}, err
	}
	for key, n := range e.Usage {
		if factor, ok := f.UsageFactors[key]; ok {
			v, err := adjusted(n, factor)
			if err != nil {
				return Estimate{}, fmt.Errorf("%s: %w", key, err)
			}
			e.Usage[key] = v
		}
	}
	return e, nil
}

// density 保存 value × capacity / usage。分子最多 126 位，比较时交叉乘积最多 189 位。
type density struct {
	free    bool   // 成本为零且有正收益
	hi, lo  uint64 // 分子的高、低 64 位
	divisor uint64 // 主导资源的预估用量
}

// product 返回从高到低的三个字，避免堆比较时分配大整数或损失精度。
func (d density) product(n uint64) [3]uint64 {
	mid, lo := bits.Mul64(d.lo, n)
	hi, extra := bits.Mul64(d.hi, n)
	mid, carry := bits.Add64(mid, extra, 0)
	return [3]uint64{hi + carry, mid, lo}
}

func (d density) compare(other density) int {
	if d.free != other.free {
		if d.free {
			return 1
		}
		return -1
	}
	a, b := d.product(other.divisor), other.product(d.divisor)
	return slices.Compare(a[:], b[:])
}

func score(value int64, cost, capacity Estimate, allowZero bool) (density, []string, error) {
	var missing []string
	if cost.DurationMS == 0 {
		missing = append(missing, "estimated_duration_ms")
	}
	// 直接比较两个用量占比，最大乘积为两个非负 int64 的乘积。
	usage, limit := uint64(0), uint64(1)
	if capacity.DurationMS > 0 {
		usage, limit = uint64(cost.DurationMS), uint64(capacity.DurationMS)
	}
	for key, cap := range capacity.Usage {
		n, ok := cost.Usage[key]
		if !ok {
			missing = append(missing, key)
			continue
		}
		ah, al := bits.Mul64(uint64(n), limit)
		bh, bl := bits.Mul64(usage, uint64(cap))
		if ah > bh || ah == bh && al > bl {
			usage, limit = uint64(n), uint64(cap)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return density{}, missing, nil
	}
	if usage == 0 {
		if !allowZero {
			return density{}, nil, errors.New("zero scoring cost not allowed for task type")
		}
		return density{free: value > 0, divisor: 1}, nil, nil
	}
	hi, lo := bits.Mul64(uint64(value), limit)
	return density{hi: hi, lo: lo, divisor: usage}, nil, nil
}

// ValidateSpec 在受理前排除会破坏整个队列的非法估计。未知成本可以等待补齐。
func (p Policy) ValidateSpec(s api.TaskSpec) error {
	_, _, _, err := p.evaluate(s, Forecast{})
	return err
}

func (p Policy) evaluate(s api.TaskSpec, f Forecast) (Estimate, density, []string, error) {
	profile, ok := p.Types[s.TaskType]
	capacity, configured := p.Capacities[s.Group]
	switch {
	case !ok:
		return Estimate{}, density{}, nil, fmt.Errorf("%w: %q", ErrUnknownTaskType, s.TaskType)
	case !configured:
		return Estimate{}, density{}, nil, fmt.Errorf("%w: %q", ErrUnknownGroup, s.Group)
	case s.ExpectedValue < 0:
		return Estimate{}, density{}, nil, ErrNegativeValue
	}
	if err := validateTimes(s); err != nil {
		return Estimate{}, density{}, nil, err
	}
	cost, err := effective(s, profile.Defaults, f)
	if err != nil {
		return Estimate{}, density{}, nil, err
	}
	rank, missing, err := score(s.ExpectedValue, cost, capacity, profile.AllowZeroCost)
	return cost, rank, missing, err
}
