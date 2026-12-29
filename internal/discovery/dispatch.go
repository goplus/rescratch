package discovery

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"time"
)

// BatchPayload 只在调度边界构造，持久化的是每个目标已有的不可变原单。
type BatchPayload struct{ Members []TaskSpec }

func (p BatchPayload) taskType() TaskType {
	if len(p.Members) == 0 {
		return ""
	}
	return p.Members[0].TaskType
}

// 同一评论或归档批次中每个作品只有一个执行位置。修复按素材或用户去重。
func (p BatchPayload) validate(parent TaskSpec) error {
	limit := map[Group]int{GroupArchive: 512, GroupComments: 2000, GroupRepair: 256}
	if len(p.Members) > limit[parent.Group] {
		return ErrConflict
	}
	keys := map[WorkKey]bool{}
	projects := map[ProjectID]bool{}
	assets := map[AssetMD5Ext]bool{}
	users := map[int64]bool{}
	for _, m := range p.Members {
		if _, nested := m.Payload.(BatchPayload); nested || m.Group != parent.Group || m.Submitter != parent.Submitter || keys[m.WorkKey] || m.Validate() != nil {
			return ErrConflict
		}
		keys[m.WorkKey] = true
		switch v := m.Payload.(type) {
		case AvatarPayload:
			if users[v.UserID] || len(assets) > 0 {
				return ErrConflict
			}
			users[v.UserID] = true
		case RepairPayload:
			if assets[v.AssetMD5Ext] || len(users) > 0 {
				return ErrConflict
			}
			assets[v.AssetMD5Ext] = true
		default:
			id := memberProject(m.Payload)
			if projects[id] {
				return ErrConflict
			}
			projects[id] = true
		}
	}
	return nil
}

type DispatchBatch struct {
	cost    batchCost
	Key     WorkKey
	Sealed  bool
	RetryAt *time.Time
	Members []Submission
}
type BatchStore interface {
	OpenBatch(context.Context, Group, bool, time.Time) (*DispatchBatch, error)
	StageBatch(*DispatchBatch) Repository
	ClaimCollectionBatch(context.Context, *DispatchBatch, Group, int, time.Time, CollectionDefaults, UsageDefaults) (bool, bool, error)
	RefreshCandidates(context.Context, int, time.Time) ([]Candidate, []ScanInput, error)
	ClaimRefreshBatch(context.Context, *DispatchBatch, []Candidate) error
	SealBatch(context.Context, *DispatchBatch) error
	PrepareBatch(context.Context, WorkKey, time.Time) (bool, error)
	BindBatch(context.Context, Feedback, time.Time) error
	DispatchMembers(context.Context, WorkKey) ([]Submission, error)
	ApplyMembers(context.Context, []InboxEvent, []MetadataResult, []*CollectionResult, []TaskType, time.Time) error
	FinishDispatch(context.Context, InboxEvent, time.Time) error
}

func (b *DispatchBatch) Spec() (TaskSpec, error) {
	if len(b.Members) == 0 {
		return TaskSpec{}, ErrConflict
	}
	spec := b.Members[0].Spec
	spec.WorkKey = b.Key
	spec.DedupeKey = nil
	spec.ExpectedValue = 0
	spec.EstimatedUsage = Usage{new(RequestCount), new(ByteCount), new(ByteCount), new(Milliseconds)}
	spec.EstimatedDurationMS = new(Milliseconds)
	var batch BatchPayload
	var meta MetadataPayload
	for _, member := range b.Members {
		s := member.Spec
		if s.Group != spec.Group || s.TaskType != spec.TaskType || s.Submitter != spec.Submitter || !s.EstimatedUsage.Complete() {
			return TaskSpec{}, ErrConflict
		}
		if member.WorkKey != s.WorkKey {
			return TaskSpec{}, ErrConflict
		}
		if err := s.Validate(); err != nil {
			return TaskSpec{}, err
		}
		if s.DueAt != nil && (spec.DueAt == nil || s.DueAt.Before(*spec.DueAt)) {
			spec.DueAt = s.DueAt
		}
		if s.ExpiresAt != nil && (spec.ExpiresAt == nil || s.ExpiresAt.Before(*spec.ExpiresAt)) {
			spec.ExpiresAt = s.ExpiresAt
		}
		if s.EligibleAt.After(spec.EligibleAt) {
			spec.EligibleAt = s.EligibleAt
		}
		a, u := spec.EstimatedUsage, s.EstimatedUsage
		if !sum(&spec.ExpectedValue, s.ExpectedValue) || !sum(a.HTTPRequests, *u.HTTPRequests) || !sum(a.DownloadBytes, *u.DownloadBytes) || !sum(a.UploadBytes, *u.UploadBytes) || !sum(a.WorkerMS, *u.WorkerMS) {
			return TaskSpec{}, ErrConflict
		}
		if s.EstimatedDurationMS == nil {
			spec.EstimatedDurationMS = nil
		} else if spec.EstimatedDurationMS != nil && !sum(spec.EstimatedDurationMS, *s.EstimatedDurationMS) {
			return TaskSpec{}, ErrConflict
		}
		if p, ok := s.Payload.(MetadataPayload); ok {
			if s.Group != GroupRefresh || len(p.ProjectIDs) != 1 || p.RecoveryRef != nil && len(b.Members) > 1 || len(meta.ProjectIDs) > 0 && meta.CollectAvatar != p.CollectAvatar {
				return TaskSpec{}, ErrConflict
			}
			meta.ProjectIDs = append(meta.ProjectIDs, p.ProjectIDs[0])
			meta.CollectAvatar = p.CollectAvatar
			meta.RecoveryRef = p.RecoveryRef
		} else {
			batch.Members = append(batch.Members, s)
		}
	}
	if spec.Group == GroupRefresh {
		slices.Sort(meta.ProjectIDs)
		spec.Payload = meta
	} else {
		spec.Payload = batch
	}
	return spec, spec.Validate()
}
func sum[T ~int64](v *T, n T) bool {
	if n < 0 || *v > math.MaxInt64-n {
		return false
	}
	*v += n
	return true
}

func (e Engine) submitBatch(ctx context.Context, store BatchStore, g Group, now time.Time) (bool, bool, error) {
	limit := e.Settings.BatchLimits[g]
	track, _ := g.TaskType()
	if track == TaskRepair {
		track = TaskArchive
	}
	create := limit > 1 && e.Settings.Enabled && slices.Contains(e.Settings.Track, track)
	b, err := store.OpenBatch(ctx, g, create, now)
	if err != nil || b == nil {
		return false, false, err
	}
	if b.RetryAt != nil && (!e.Settings.Enabled || now.Before(*b.RetryAt)) {
		return true, false, nil
	}
	if b.RetryAt != nil {
		ready, err := store.PrepareBatch(ctx, b.Key, now)
		if err != nil || !ready {
			return true, false, err
		}
	}
	localProgress := false
	if !b.Sealed {
		if !e.Settings.Enabled {
			return true, false, nil
		}
		e.Defaults = &batchDefaults{source: e.Defaults, cache: map[ExecutionMode]UsageDefault{}}
		// 未封批的成员已在领取时落库，重启直接封批，避免混用两次配置。
		if len(b.Members) == 0 && create {
			if g == GroupRefresh {
				err = e.fillRefresh(ctx, store, b, limit, now)
			} else {
				stage := store.StageBatch(b)
				start := time.Now()
				for len(b.Members) < limit && time.Since(start) < 5*time.Second {
					if g == GroupArchive || g == GroupComments {
						more, local, claimErr := store.ClaimCollectionBatch(ctx, b, g, min(64, limit-len(b.Members)), now, e.Settings.Collection, e.Defaults)
						if claimErr != nil {
							err = claimErr
							break
						}
						localProgress = localProgress || local
						if more {
							continue
						}
						break
					}
					var item *Submission
					var local bool
					item, local, err = stage.ClaimCollection(ctx, g, now, e.Settings.Collection, e.Defaults)
					if err != nil || item == nil && !local {
						break
					}
					localProgress = localProgress || local
					if item != nil {
						b.Members = append(b.Members, *item)
					}
				}
			}
			if err != nil && !errors.Is(err, ErrStaleCandidate) {
				return true, false, err
			}
		}
		if err = store.SealBatch(ctx, b); err != nil {
			return true, false, err
		}
		if len(b.Members) == 0 {
			return true, localProgress, nil
		}
	}
	slices.SortFunc(b.Members, func(a, b Submission) int { return strings.Compare(string(a.WorkKey), string(b.WorkKey)) })
	spec, err := b.Spec()
	if err != nil {
		return true, false, err
	}
	f, err := e.Core.SubmitTask(ctx, spec)
	if err != nil {
		return true, false, err
	}
	if err = f.Validate(spec); err != nil {
		return true, false, err
	}
	return true, true, store.BindBatch(ctx, f, now)
}

func (e Engine) applyDispatch(ctx context.Context, event InboxEvent, now time.Time) (bool, error) {
	store, ok := e.Store.(BatchStore)
	if !ok {
		return false, ErrConflict
	}
	members, err := store.DispatchMembers(ctx, event.BatchKey)
	if err != nil {
		return false, err
	}
	if len(members) == 0 {
		return false, ErrConflict
	}
	meta := map[ProjectID]MetadataResult{}
	results := map[WorkKey]ItemResult{}
	if event.ResultRef == nil && event.TaskStatus == TaskSucceeded {
		return false, ErrConflict
	}
	if event.ResultRef != nil {
		var cursor *Cursor
		seen := map[Cursor]bool{}
		for {
			start := time.Now()
			page, err := e.Results.ReadResult(ctx, *event.ResultRef, cursor, 100)
			e.recordStage(StageReadResult, event.Group, start, err)
			if err != nil {
				return false, err
			}
			if page.Version != 1 || page.TaskID != event.TaskID || page.Collection != nil || len(page.Items)+len(page.Results) == 0 || len(page.Items)+len(page.Results) > 100 {
				return false, ErrConflict
			}
			for _, r := range page.Items {
				if _, ok := meta[r.ProjectID]; ok || !r.Measured.valid() {
					return false, ErrConflict
				}
				meta[r.ProjectID] = r
			}
			for _, r := range page.Results {
				if _, ok := results[r.Key]; ok || !r.Measured.valid() {
					return false, ErrConflict
				}
				results[r.Key] = r
			}
			if len(meta)+len(results) > len(members) {
				return false, ErrConflict
			}
			if page.NextCursor == nil {
				break
			}
			if *page.NextCursor == "" || seen[*page.NextCursor] {
				return false, ErrConflict
			}
			seen[*page.NextCursor] = true
			cursor = page.NextCursor
		}
		if len(meta)+len(results) != len(members) {
			return false, ErrConflict
		}
	}
	for _, s := range members {
		if s.TaskID == nil || s.Target == nil || s.Spec.Group != event.Group {
			return false, ErrConflict
		}
		if event.ResultRef == nil {
			continue
		}
		if p, ok := s.Spec.Payload.(MetadataPayload); ok {
			if len(p.ProjectIDs) != 1 {
				return false, ErrConflict
			}
			id := p.ProjectIDs[0]
			r, ok := meta[id]
			if !ok {
				return false, ErrConflict
			}
			if err = ValidateResults(p.ProjectIDs, []MetadataResult{r}); err != nil {
				return false, err
			}
			if (r.Outcome == OutcomeSaved || r.Outcome == OutcomeUnchanged) && r.Snapshot == nil {
				return false, ErrConflict
			}
		} else {
			r, ok := results[s.WorkKey]
			if !ok || r.ProjectID != memberProject(s.Spec.Payload) || (r.Result == nil) == (r.ErrorCode == "") || r.Result != nil && r.Result.ProjectID != r.ProjectID {
				return false, ErrConflict
			}
		}
	}
	var failures error
	for part := range slices.Chunk(members, 100) {
		started := time.Now()
		err = e.applyMembers(ctx, store, event, part, meta, results, now)
		e.recordStage(StageWriteResult, event.Group, started, err)
		failures = errors.Join(failures, err)
	}
	if failures != nil {
		return false, failures
	}
	return true, store.FinishDispatch(ctx, event, now)
}

func (u *ItemUsage) valid() bool {
	return u == nil || u.Duration >= 0 && u.Usage.Complete() && u.Usage.Validate() == nil
}

func (e Engine) applyMembers(ctx context.Context, store BatchStore, event InboxEvent, members []Submission, meta map[ProjectID]MetadataResult, results map[WorkKey]ItemResult, now time.Time) error {
	var events []InboxEvent
	var items []MetadataResult
	var detail []*CollectionResult
	for _, s := range members {
		if s.AppliedAt != nil {
			continue
		}
		child := event
		child.ID = EventID("member/" + string(s.WorkKey))
		child.TaskID = *s.TaskID
		child.TargetID = &s.Target.TargetID
		child.BatchKey = ""
		child.Facts.ActualUsage = nil
		child.Facts.ActualDurationMS = nil
		child.Facts.Metadata = nil
		result := results[s.WorkKey]
		if result.ErrorCode != "" {
			child.TaskStatus = TaskFailed
			child.ResultRef = nil
			child.Facts.ErrorCode = &result.ErrorCode
		}
		if p, ok := s.Spec.Payload.(MetadataPayload); ok {
			id := p.ProjectIDs[0]
			item := meta[id]
			if event.ResultRef == nil {
				item = MetadataResult{ProjectID: id, Outcome: OutcomeUnknown, ErrorCode: event.Facts.ErrorCode}
			}
			child.Measured = item.Measured
			items = append(items, item)
		} else {
			if result.Result != nil && event.TaskStatus == TaskFailed && event.ResultRef != nil {
				child.TaskStatus = TaskSucceeded
				child.Facts.ErrorCode = nil
			}
			child.Measured = result.Measured
			detail = append(detail, result.Result)
		}
		events = append(events, child)
	}
	if len(events) == 0 {
		return nil
	}
	return store.ApplyMembers(ctx, events, items, detail, e.Settings.Track, now)
}

func memberProject(p Payload) ProjectID {
	switch v := p.(type) {
	case ArchivePayload:
		return v.ProjectID
	case CommentsPayload:
		return v.ProjectID
	case RepairPayload:
		return v.ProjectID
	case AvatarPayload:
		return v.ProjectID
	}
	return 0
}

// 一张单内同一任务类型和执行模式复用一次 Core 基准查询。
type batchDefaults struct {
	source UsageDefaults
	cache  map[ExecutionMode]UsageDefault
}

func (c *batchDefaults) Defaults(ctx context.Context, t TaskType, m ExecutionMode) (UsageDefault, error) {
	if v, ok := c.cache[m]; ok {
		return v, nil
	}
	v, err := c.source.Defaults(ctx, t, m)
	if err == nil {
		c.cache[m] = v
	}
	return v, err
}

// 组批预算只决定封批时机，首个超大作品仍可独立派发。
type batchCost struct {
	requests         RequestCount
	upload, download ByteCount
	worker, elapsed  Milliseconds
}

func (c *batchCost) add(s TaskSpec) bool {
	u := s.EstimatedUsage
	if !sum(&c.requests, *u.HTTPRequests) || !sum(&c.upload, *u.UploadBytes) || !sum(&c.download, *u.DownloadBytes) || !sum(&c.worker, *u.WorkerMS) || s.EstimatedDurationMS != nil && !sum(&c.elapsed, *s.EstimatedDurationMS) {
		return false
	}
	return c.upload <= 640<<20 && c.download <= 1<<30 && c.requests <= 10000 && c.worker <= 12_000_000 && c.elapsed <= 1_800_000
}
func (b *DispatchBatch) CanAppend(spec TaskSpec, estimate Estimate) bool {
	if !spec.EstimatedUsage.Complete() {
		return false
	}
	if len(b.Members) == 0 {
		b.cost.add(spec)
		return true
	}
	first := b.Members[0]
	if spec.Group != first.Spec.Group || spec.TaskType != first.Spec.TaskType {
		return false
	}
	switch p := spec.Payload.(type) {
	case MetadataPayload:
		prior, ok := first.Spec.Payload.(MetadataPayload)
		a, aok := estimate.Inputs.(ScanEstimateInputs)
		z, zok := first.Estimate.Inputs.(ScanEstimateInputs)
		if !ok || !aok || !zok || a.Follow == nil || z.Follow == nil {
			return false
		}
		if prior.CollectAvatar != p.CollectAvatar || prior.RecoveryRef != nil || p.RecoveryRef != nil || a.Follow.Band != z.Follow.Band {
			return false
		}
	case ArchivePayload, CommentsPayload:
		for _, m := range b.Members {
			if memberProject(m.Spec.Payload) == memberProject(spec.Payload) {
				return false
			}
		}
	case AvatarPayload:
		if _, ok := first.Spec.Payload.(AvatarPayload); !ok {
			return false
		}
		for _, m := range b.Members {
			if a, ok := m.Spec.Payload.(AvatarPayload); !ok || a.UserID == p.UserID {
				return false
			}
		}
	case RepairPayload:
		if _, ok := first.Spec.Payload.(RepairPayload); !ok {
			return false
		}
		for _, m := range b.Members {
			if a, ok := m.Spec.Payload.(RepairPayload); !ok || a.AssetMD5Ext == p.AssetMD5Ext {
				return false
			}
		}
	}
	next := b.cost
	if !next.add(spec) {
		return false
	}
	b.cost = next
	return true
}

func (e Engine) fillRefresh(ctx context.Context, store BatchStore, b *DispatchBatch, limit int, now time.Time) error {
	candidates, inputs, err := store.RefreshCandidates(ctx, limit, now)
	if err != nil {
		return err
	}
	for i, c := range candidates {
		spec, estimate, err := e.scanSpec(ctx, GroupRefresh, &c, inputs[i])
		if err != nil {
			return err
		}
		if !b.CanAppend(spec, estimate) {
			break
		}
		b.Members = append(b.Members, Submission{WorkKey: spec.WorkKey, Spec: spec, Estimate: estimate, Target: c.Target, CreatedAt: estimate.AsOf})
	}
	if len(b.Members) == 0 {
		return nil
	}
	err = store.ClaimRefreshBatch(ctx, b, candidates[:len(b.Members)])
	if err != nil {
		b.Members = nil
	}
	return err
}
