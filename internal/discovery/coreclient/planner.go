package coreclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	sc "github.com/goplus/rescratch/api/scheduler/client"
	d "github.com/goplus/rescratch/internal/discovery"
)

// Planner 使用 #210 的站点协议。提交与消费可独立运行。
type Planner struct {
	Site   *sc.Client
	Store  PlanStore
	Policy d.RevisitPolicy
	Now    func() time.Time
	Limit  int
	pause  map[d.Group]time.Time
	pollAt time.Time
}

type PlanStore interface {
	d.ScanCheckpoints
	ClaimPlans(context.Context, string, time.Time, int) ([]d.PlanItem, error)
	BindPlans(context.Context, []d.ScanReply, time.Time) error
	ApplyTerminals(context.Context, []d.Terminal, d.RevisitPolicy, time.Time) ([]string, error)
	PendingAcks(context.Context, time.Time, int) ([]string, error)
	FinishAcks(context.Context, []string) error
	StalePlan(context.Context, time.Time) (*d.Terminal, error)
}

func (p *Planner) submit(ctx context.Context, group d.Group, kind string, items []d.PlanItem) (d.ScanAdmission, error) {
	req := sc.BatchSubmission{Group: string(group), Admission: kind, TaskType: "scratch.project.collect.v1"}
	for _, v := range items {
		data, err := json.Marshal(struct {
			Project d.ProjectID `json:"project_id"`
			Mode    string      `json:"mode"`
		}{v.ID, v.Mode})
		if err != nil {
			return d.ScanAdmission{}, err
		}
		req.Items = append(req.Items, sc.SubmissionItem{Key: string(v.Key), Payload: data, EligibleAt: v.EligibleAt.UTC(), ExpectedValue: 1})
	}
	reply, err := p.Site.SubmitTasks(ctx, req)
	if err != nil {
		return d.ScanAdmission{}, err
	}
	if reply.Group != req.Group || len(reply.Items) != len(items) || reply.RetryMS < 0 || reply.RetryMS > 86400000 ||
		reply.Capacity != nil && (*reply.Capacity < 0 || *reply.Capacity == 0 && reply.RetryMS == 0) {
		return d.ScanAdmission{}, d.ErrConflict
	}
	if reply.RetryMS > 0 {
		if p.pause == nil {
			p.pause = make(map[d.Group]time.Time)
		}
		p.pause[group] = p.Now().Add(time.Duration(reply.RetryMS) * time.Millisecond)
	}
	a := d.ScanAdmission{Group: group, RetryAfter: time.Duration(reply.RetryMS) * time.Millisecond}
	if kind == "prefix" {
		if reply.AcceptedCount == nil {
			return a, d.ErrConflict
		}
		a.AcceptedCount = *reply.AcceptedCount
	}
	for _, r := range reply.Items {
		a.Items = append(a.Items, d.ScanReply{Key: d.WorkKey(r.Key), Task: d.TaskID(r.ID), Status: r.Status, Code: r.Code})
	}
	return a, nil
}

func (p *Planner) Scan(ctx context.Context) (bool, error) {
	return d.SubmitScanStep(ctx, p.Store, func(ctx context.Context, w d.ScanWindow) (d.ScanAdmission, error) {
		mode := "discovery"
		if w.Round > 1 {
			mode = "rescan"
		}
		items := make([]d.PlanItem, len(w.IDs))
		for i, id := range w.IDs {
			items[i] = d.PlanItem{ID: id, Mode: mode, Key: w.Key(id), EligibleAt: w.EligibleAt}
		}
		return p.submit(ctx, w.Group(), "prefix", items)
	}, p.Limit, time.Minute, p.Now, p.pause)
}

func (p *Planner) SubmitDue(ctx context.Context, mode string) (bool, error) {
	if p.Now().Before(p.pause[d.Group("scratch-"+mode)]) {
		return false, nil
	}
	items, err := p.Store.ClaimPlans(ctx, mode, p.Now(), p.Limit)
	if err != nil || len(items) == 0 {
		return false, err
	}
	a, err := p.submit(ctx, d.Group("scratch-"+mode), "independent", items)
	if err != nil {
		return false, err
	}
	keys := map[d.WorkKey]bool{}
	for _, i := range items {
		keys[i.Key] = true
	}
	tasks := map[d.TaskID]bool{}
	for _, r := range a.Items {
		if !keys[r.Key] {
			return false, d.ErrConflict
		}
		delete(keys, r.Key)
		switch r.Status {
		case "accepted", "reused":
			if r.Task == "" || tasks[r.Task] || r.Code != "" {
				return false, d.ErrConflict
			}
			tasks[r.Task] = true
		case "rejected":
			if r.Code == "" || r.Task != "" {
				return false, d.ErrConflict
			}
		default:
			return false, d.ErrConflict
		}
	}
	retry := p.Now().Add(max(a.RetryAfter, time.Second))
	return len(tasks) > 0, p.Store.BindPlans(ctx, a.Items, retry)
}

func terminal(v sc.ResultItem) (d.Terminal, error) {
	r := d.Terminal{PlanItem: d.PlanItem{ID: d.ProjectID(v.Project), Mode: v.Mode, Key: d.WorkKey(v.Key)}, Task: d.TaskID(v.ID), Finished: v.Finished}
	if r.ID <= 0 || r.Task == "" || r.Key == "" || r.Finished.IsZero() {
		return r, d.ErrInvalidEvent
	}
	switch v.Status {
	case "succeeded":
		var facts struct {
			Version  int        `json:"version"`
			Outcome  string     `json:"outcome"`
			Observed time.Time  `json:"observed_at"`
			Changes  *d.Changes `json:"changes"`
		}
		if json.Unmarshal(v.Facts, &facts) != nil || facts.Version != 1 || facts.Observed.IsZero() {
			return r, d.ErrInvalidEvent
		}
		switch facts.Outcome {
		case "saved", "partial", "inaccessible":
			r.Outcome, r.Observed, r.Changes = facts.Outcome, facts.Observed, facts.Changes
		default:
			return r, d.ErrInvalidEvent
		}
	case "failed", "expired", "cancelled":
		if v.Error == "" {
			return r, d.ErrInvalidEvent
		}
		r.Outcome = string(v.Status)
	default:
		return r, d.ErrInvalidEvent
	}
	return r, nil
}

func (p *Planner) ack(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	reply, err := p.Site.AckResults(ctx, ids)
	if err != nil {
		return err
	}
	expected := map[string]bool{}
	for _, id := range ids {
		expected[id] = true
	}
	var confirmed []string
	for _, item := range reply {
		if !expected[item.ID] {
			return d.ErrConflict
		}
		delete(expected, item.ID)
		if item.Status == "acked" || item.Status == "already_acked" {
			confirmed = append(confirmed, item.ID)
		}
	}
	if err = p.Store.FinishAcks(ctx, confirmed); err != nil {
		return err
	}
	if len(confirmed) != len(ids) {
		return fmt.Errorf("confirmed %d of %d results", len(confirmed), len(ids))
	}
	return nil
}

// Collect 优先恢复丢失的 ACK，单个异常不阻塞其余结果。
func (p *Planner) Collect(ctx context.Context) (bool, error) {
	limit := min(p.Limit, 1000)
	pending, err := p.Store.PendingAcks(ctx, p.Now(), limit)
	if err != nil {
		return false, err
	}
	ackErr := p.ack(ctx, pending)
	if p.Now().Before(p.pollAt) {
		return len(pending) > 0, ackErr
	}
	page, err := p.Site.PullResults(ctx, limit)
	if err != nil {
		return false, errors.Join(ackErr, err)
	}
	if page.Items == nil || len(page.Items) > limit {
		return false, d.ErrConflict
	}
	if len(page.Items) == 0 && page.WaitMS > 0 && page.WaitMS <= 60000 {
		p.pollAt = p.Now().Add(time.Duration(page.WaitMS) * time.Millisecond)
	}
	if len(page.Items) == 0 {
		v, err := p.Store.StalePlan(ctx, p.Now())
		if err != nil {
			return false, errors.Join(ackErr, err)
		}
		if v != nil {
			snap, err := p.Site.GetTask(ctx, string(v.Task))
			if err != nil {
				return false, errors.Join(ackErr, err)
			}
			switch snap.Status {
			case "succeeded", "failed", "expired", "cancelled":
				if snap.OccurredAt == nil {
					return false, d.ErrInvalidEvent
				}
				page.Items = append(page.Items, sc.ResultItem{ID: snap.TaskID, Key: string(v.Key), Project: int64(v.ID), Mode: v.Mode, Status: snap.Status, Finished: *snap.OccurredAt, Error: snap.ErrorCode, Facts: snap.Facts})
			}
		}
	}
	var facts []d.Terminal
	var invalid error
	seen := map[string]bool{}
	for _, v := range page.Items {
		r, err := terminal(v)
		if err != nil || seen[v.ID] {
			invalid = d.ErrInvalidEvent
			continue
		}
		seen[v.ID] = true
		facts = append(facts, r)
	}
	ids, err := p.Store.ApplyTerminals(ctx, facts, p.Policy, p.Now())
	if err != nil {
		return false, err
	}
	return len(ids) > 0 || len(pending) > 0, errors.Join(ackErr, invalid, p.ack(ctx, ids))
}
