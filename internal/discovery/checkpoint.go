package discovery

import (
	"context"
	"fmt"
	"slices"
	"time"
)

const MaxScanWindow = 2000

// ScanWindow 固定一次提交的输入。区间内的空洞已经由独立计划覆盖。
type ScanWindow struct {
	Range      RangeID
	Round      int64
	Revision   Revision
	Low        ProjectID
	IDs        []ProjectID
	EligibleAt time.Time
}

func (w ScanWindow) Key(id ProjectID) WorkKey {
	return WorkKey(fmt.Sprintf("scratch/scan/%d/%d/%d", w.Range, w.Round, id))
}

func (w ScanWindow) Group() Group {
	if w.Round == 1 {
		return GroupDiscovery
	}
	return GroupRescan
}

// ScanAdmission 只描述首扫和区间复扫的有序响应。
type ScanAdmission struct {
	Group         Group
	AcceptedCount int
	Items         []ScanReply
	RetryAfter    time.Duration
}

type ScanReply struct {
	Key    WorkKey
	Task   TaskID
	Status string
	Code   string
}

// CheckPrefix 拒绝缺项、乱序以及越过拒绝项受理的响应。
func (w ScanWindow) CheckPrefix(a ScanAdmission) error {
	if len(w.IDs) == 0 || a.Group != w.Group() || a.AcceptedCount < 0 || a.AcceptedCount > len(w.IDs) || len(a.Items) != len(w.IDs) || a.RetryAfter < 0 {
		return ErrConflict
	}
	seen := make(map[TaskID]bool, a.AcceptedCount)
	for i, r := range a.Items {
		if r.Key != w.Key(w.IDs[i]) {
			return ErrConflict
		}
		switch {
		case i < a.AcceptedCount:
			if (r.Status != "accepted" && r.Status != "reused") || r.Task == "" || seen[r.Task] || r.Code != "" {
				return ErrConflict
			}
			seen[r.Task] = true
		case i == a.AcceptedCount:
			if r.Status != "rejected" || r.Code == "" || r.Task != "" || (r.Code == "QUEUE_FULL" && a.RetryAfter <= 0) {
				return ErrConflict
			}
		default:
			if r.Status != "not_attempted" || r.Task != "" {
				return ErrConflict
			}
		}
	}
	return nil
}

// ScanCheckpoints 持久化外部调用两侧的短事务。
type ScanCheckpoints interface {
	FreezeScan(context.Context, time.Time, int, time.Duration, map[Group]time.Time) (*ScanWindow, bool, error)
	CommitScan(context.Context, ScanWindow, ScanAdmission, time.Time) error
}

// SubmitScanStep 在提交前固定窗口，传输失败后由下一次领取恢复。
// 只有 Core 已经受理的连续前缀可以推进，明确拒绝的单项单独留待核对。
func SubmitScanStep(ctx context.Context, store ScanCheckpoints, submit func(context.Context, ScanWindow) (ScanAdmission, error), limit int, timeout time.Duration, now func() time.Time, pauses map[Group]time.Time) (bool, error) {
	w, progress, err := store.FreezeScan(ctx, now(), limit, timeout, pauses)
	if err != nil || w == nil {
		return progress, err
	}
	request := *w
	request.IDs = slices.Clone(w.IDs)
	call, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	a, err := submit(call, request)
	if err != nil {
		return false, err
	}
	if err = store.CommitScan(ctx, *w, a, now()); err != nil {
		return false, err
	}
	if a.AcceptedCount < len(a.Items) && a.Items[a.AcceptedCount].Code != "QUEUE_FULL" {
		return a.AcceptedCount > 0, fmt.Errorf("scan submission %s: %s", a.Items[a.AcceptedCount].Key, a.Items[a.AcceptedCount].Code)
	}
	return a.AcceptedCount > 0, nil
}
