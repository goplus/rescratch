package discovery

import (
	"math"
	"slices"
	"time"
)

const day = 24 * time.Hour

// Metrics 保留真实零值，未采到的计数为空。
type Metrics struct {
	Views     *Count `json:"views"`     // 累计浏览量
	Loves     *Count `json:"loves"`     // 累计点赞量
	Favorites *Count `json:"favorites"` // 累计收藏量
}

func (m Metrics) Values() [3]*Count {
	return [3]*Count{m.Views, m.Loves, m.Favorites}
}

type Observation struct {
	ObservationID int64     `json:"observationId"` // Archive 观察编号，同一作品跨页去重
	ObservedAt    time.Time `json:"observedAt"`    // 成功采样时间
	Metrics                 // 该次采样的三个计数
}

// Rates 按浏览、点赞、收藏排列，缺测项为空。
type Rates [3]*float64

// Distribution 的各项按增速升序排列，每个作品至多计一次。
type Distribution [3][]float64

// Reference 在对应指标中返回严格小于给定增速的作品数和总数。
type Reference interface {
	Rank(metric int, rate float64) (int64, int64)
}

func (r Distribution) Rank(metric int, rate float64) (int64, int64) {
	n, _ := slices.BinarySearch(r[metric], rate)
	return int64(n), int64(len(r[metric]))
}

type HeatDecision struct {
	Version      RuleVersion   // 热度规则版本
	ReferenceDay time.Time     // 参考分布截止的 UTC 零点
	SharedAt     *time.Time    // 首次公开时间，未知时不触发新作保护
	Samples      []Observation // 参与本次计算的最近三次采样，按时间升序
	Growth       Rates         // 浏览、点赞、收藏的每日增量
	Percentiles  Rates         // 同序的百分位分数，样本不足时为空
	Score        *float64      // 加权分数，分档前不取整
	Reason       string        // 最终决定排期的规则
	Level        Heat          // 0 表示待分级
	Source       HeatSource    // 下一轮需要的连续记录
	Next         time.Time     // 下次允许复访时间
}

// Growth 按实际间隔折算每日增量，缺测维度不参与排名。
func Growth(a, b Observation) (r Rates) {
	elapsed := b.ObservedAt.Sub(a.ObservedAt).Seconds()
	if elapsed <= 0 {
		return
	}
	for i, x := range a.Values() {
		if y := b.Values()[i]; x != nil && y != nil {
			g := float64(max(0, *y-*x)) * 86400 / elapsed
			r[i] = &g
		}
	}
	return
}

// Grade 的历史输入按采样时间升序，当前采样在最后一位。
func Grade(samples []Observation, shared *time.Time, prior Heat, source HeatSource, ref Reference) HeatDecision {
	current := samples[len(samples)-1]
	now := current.ObservedAt
	source.RuleVersion = "heat.v1"
	h := HeatDecision{
		Version:      source.RuleVersion,
		ReferenceDay: now.UTC().Truncate(day),
		SharedAt:     shared,
		Samples:      samples[max(0, len(samples)-3):],
		Level:        prior,
		Reason:       "insufficient",
	}
	var prev Observation
	if len(samples) > 1 {
		prev = samples[len(samples)-2]
		h.Growth = Growth(prev, current)
	}
	complete, changed := true, false
	for i, v := range current.Values() {
		if v == nil {
			complete = false
			continue
		}
		if old := prev.Values()[i]; old != nil && *v != *old {
			changed = true
		}
	}
	if !complete {
		source.CompleteSamples = 0
		source.UnchangedSince = nil
	} else {
		if changed || source.UnchangedSince == nil {
			source.CompleteSamples = 0
			source.UnchangedSince = &now
		}
		source.CompleteSamples++
	}
	var sum, weights float64
	for i, w := range []float64{40, 25, 20} {
		g := h.Growth[i]
		if g == nil {
			continue
		}
		n, total := ref.Rank(i, *g)
		if total < 100 {
			continue
		}
		p := float64(n) * 100 / float64(total)
		h.Percentiles[i] = &p
		sum += w * p
		weights += w
	}
	if weights > 0 {
		score := sum / weights
		h.Score = &score
	}
	rapid := false
	if len(samples) >= 3 && h.Percentiles[0] != nil && *h.Percentiles[0] >= 90 {
		old := Growth(samples[len(samples)-3], prev)[0]
		rapid = old != nil && *h.Growth[0] > *old && *h.Growth[0] >= 2*(*old)
	}
	demotions := source.ConsecutiveDemotions
	source.ConsecutiveDemotions = 0
	switch {
	case shared != nil && !shared.After(now) && now.Sub(*shared) < 7*day:
		h.Level = 1
		h.Reason = "new"
	case rapid:
		h.Level = 1
		h.Reason = "rapid"
	case complete && source.CompleteSamples >= 4 && now.Sub(*source.UnchangedSince) >= 90*day:
		h.Level = 5
		h.Reason = "unchanged"
	case prior == 5 && !changed && complete:
		h.Reason = "unchanged"
	case h.Score != nil:
		level := Heat(1)
		for _, threshold := range []float64{90, 70, 40} {
			if *h.Score < threshold {
				level++
			}
		}
		h.Reason = "score"
		if prior > 0 && prior < level {
			if demotions == 0 {
				source.ConsecutiveDemotions = 1
				h.Reason = "hold"
			} else {
				h.Level = prior + 1
				h.Reason = "demote"
			}
		} else {
			h.Level = level
		}
	case prior == 5:
		h.Level = 0
	}
	h.Source = source
	h.Next = now.Add([...]time.Duration{1, 1, 3, 7, 15, 30}[h.Level] * day)
	return h
}

func IntervalBand(group Group, elapsed time.Duration) int {
	edges := []int{2, 5, 11, 23}
	if group == GroupRescan {
		edges = []int{7, 30, 90, 180}
	}
	band := 0
	for _, days := range edges {
		if elapsed >= time.Duration(days)*day {
			band++
		}
	}
	return band
}

func RescanDelay(round int32) time.Duration {
	return [...]time.Duration{7, 30, 90, 180}[min(round, 3)] * day
}

type FollowHistory struct {
	RateWindowStart time.Time   // 收益统计窗口起点，复访 30 天，复扫 90 天
	Recovered       bool        // 同一复扫轮次已确认公开，后续恢复不再计入收益
	Group           Group       // 复访或复扫组
	Previous        *time.Time  // 原单估值时上次成功采样或不可访问时间
	Band            int         // 复访间隔档或复扫间隔档，补查沿用原档
	Positive        Count       // 本作品变化次数或本档恢复公开数
	Total           Count       // 本作品可比次数或本档确认数
	AllPositive     Count       // 同档全部作品变化次数或全部复扫恢复公开数
	AllTotal        Count       // 同档全部作品可比次数或全部复扫确认数
	Prior           Probability // 整体实测比例或冷启动值
	Weight          Count       // 平滑时整体比例折合的样本数
}

func (f *FollowHistory) value(n Count, cold Probability) (Probability, ExpectedValue, SampleSource) {
	f.Prior = cold
	src := SourceColdStart
	if f.AllTotal > 0 {
		f.Prior = Probability(float64(f.AllPositive) / float64(f.AllTotal))
		src = SourceHistory
	}
	f.Weight = 5
	if f.Group == GroupRescan {
		f.Weight = 100
	}
	p := (Probability(f.Positive) + Probability(f.Weight)*f.Prior) / Probability(f.Total+f.Weight)
	return p, ExpectedValue(math.Round(float64(p) * float64(n) * 1000)), src
}
