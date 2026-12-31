package discovery

import (
	"fmt"
	"time"
)

// RevisitPolicy 按浏览、点赞、收藏的每日增量设置快速增长阈值。0 关闭该维度。
type RevisitPolicy struct {
	Daily [3]int64
	Retry time.Duration
}

type Changes struct {
	Source    *bool  `json:"source_changed"`
	Seconds   *int64 `json:"sample_interval_seconds"`
	Views     *int64 `json:"views_delta"`
	Loves     *int64 `json:"loves_delta"`
	Favorites *int64 `json:"favorites_delta"`
}

func (p RevisitPolicy) NextLevel(prior int, c *Changes) int {
	if prior < 1 || prior > 5 || c != nil && c.Source != nil && *c.Source {
		return 1
	}
	if c == nil || c.Seconds == nil || *c.Seconds <= 0 {
		return prior
	}
	unchanged := c.Source != nil
	for i, x := range []*int64{c.Views, c.Loves, c.Favorites} {
		if x == nil || *x != 0 {
			unchanged = false
		}
		if x != nil && p.Daily[i] > 0 && float64(*x)*86400/float64(*c.Seconds) >= float64(p.Daily[i]) {
			return max(1, prior-1)
		}
	}
	if unchanged {
		return min(5, prior+1)
	}
	return prior
}

type PlanItem struct {
	ID         ProjectID
	Mode       string
	Key        WorkKey
	EligibleAt time.Time
}

type Terminal struct {
	PlanItem
	Task     TaskID
	Outcome  string
	Observed time.Time
	Finished time.Time
	Changes  *Changes
}

// ScanIdentity 只接受与提交时完全一致的键，拒绝多余后缀和跨作品结果。
func (r Terminal) ScanIdentity() (RangeID, int64, bool) {
	var w ScanWindow
	if _, err := fmt.Sscanf(string(r.Key), "scratch/scan/%d/%d/", &w.Range, &w.Round); err != nil || w.Range <= 0 || w.Round <= 0 || w.Key(r.ID) != r.Key {
		return 0, 0, false
	}
	return w.Range, w.Round, (w.Round == 1 && r.Mode == "discovery") || (w.Round > 1 && r.Mode == "rescan")
}

type Disposition struct {
	Action string
	Level  int
	Next   time.Time
}

func (p RevisitPolicy) Decide(r Terminal, prior int) (Disposition, error) {
	if r.ID <= 0 || r.Task == "" || r.Finished.IsZero() {
		return Disposition{}, ErrInvalidEvent
	}
	switch r.Outcome {
	case "saved":
		if r.Observed.IsZero() {
			return Disposition{}, ErrInvalidEvent
		}
		level := p.NextLevel(prior, r.Changes)
		return Disposition{"waiting", level, r.Observed.Add([...]time.Duration{0, 1, 3, 7, 15, 30}[level] * day)}, nil
	case "inaccessible":
		if r.Observed.IsZero() {
			return Disposition{}, ErrInvalidEvent
		}
		return Disposition{Action: "delete"}, nil
	case "failed", "expired", "partial":
		return Disposition{"retry", prior, r.Finished.Add(p.Retry)}, nil
	case "cancelled":
		return Disposition{Action: "review"}, nil
	}
	return Disposition{}, ErrInvalidEvent
}
