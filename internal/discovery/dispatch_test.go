package discovery

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"
)

func dispatchMember(key WorkKey, id ProjectID) Submission {
	s := TaskSpec{Submitter: "scratch", WorkKey: key, Group: GroupArchive, TaskType: TaskArchive, Payload: ArchivePayload{ProjectID: id, VersionKey: "obs:a"}, ExpectedValue: 2, EligibleAt: time.Unix(int64(id), 0), EstimatedUsage: Usage{new(RequestCount(1)), new(ByteCount(3)), new(ByteCount(5)), new(Milliseconds(10))}, EstimatedDurationMS: new(Milliseconds(20))}
	return Submission{WorkKey: key, TaskID: new(TaskID(key)), Target: &TargetGeneration{TargetID: TargetID(id)}, Spec: s}
}

func TestDispatchLimits(t *testing.T) {
	a, z := dispatchMember("a", 1), dispatchMember("z", 2)
	b := DispatchBatch{Key: "batch/test"}
	if _, err := b.Spec(); err == nil {
		t.Fatal("empty")
	}
	a.Spec.DedupeKey = new(DedupeKey("item"))
	a.Spec.DueAt = new(time.Unix(25, 0))
	z.Spec.ExpiresAt = new(time.Unix(30, 0))
	z.Spec.DueAt = new(time.Unix(20, 0))
	for _, m := range []Submission{a, z} {
		if !b.CanAppend(m.Spec, m.Estimate) {
			t.Fatal(m)
		}
		b.Members = append(b.Members, m)
	}
	s, err := b.Spec()
	if err != nil || s.ExpectedValue != 4 || *s.EstimatedDurationMS != 40 || s.DedupeKey != nil || !s.EligibleAt.Equal(z.Spec.EligibleAt) || !s.DueAt.Equal(*z.Spec.DueAt) || !s.ExpiresAt.Equal(*z.Spec.ExpiresAt) || *s.EstimatedUsage.UploadBytes != 10 {
		t.Fatal(s, err)
	}
	if b.CanAppend(a.Spec, a.Estimate) {
		t.Fatal("duplicate project")
	}
	for _, change := range []func(*TaskSpec){
		func(s *TaskSpec) { s.EstimatedUsage.UploadBytes = new(ByteCount(640 << 20)) },
		func(s *TaskSpec) { s.EstimatedUsage.DownloadBytes = new(ByteCount(1 << 30)) },
		func(s *TaskSpec) { s.EstimatedUsage.HTTPRequests = new(RequestCount(10_000)) },
		func(s *TaskSpec) { s.EstimatedUsage.WorkerMS = new(Milliseconds(12_000_000)) },
		func(s *TaskSpec) { s.EstimatedDurationMS = new(Milliseconds(1_800_000)) },
		func(s *TaskSpec) { s.EstimatedDurationMS = new(Milliseconds(math.MaxInt64)) },
		func(s *TaskSpec) { s.EstimatedUsage.WorkerMS = nil },
		func(s *TaskSpec) { s.Group = GroupRepair },
	} {
		m := dispatchMember("3", 3)
		change(&m.Spec)
		if b.CanAppend(m.Spec, m.Estimate) {
			t.Fatal(m)
		}
	}
	big := dispatchMember("big", 3)
	big.Spec.EstimatedUsage.UploadBytes = new(ByteCount(700 << 20))
	single := DispatchBatch{Key: "batch/big"}
	if !single.CanAppend(big.Spec, big.Estimate) {
		t.Fatal("large archive")
	}
	single.Members = []Submission{big}
	if single.CanAppend(a.Spec, a.Estimate) {
		t.Fatal("should seal")
	}
	for _, change := range []func(*Submission){
		func(m *Submission) { m.Spec.ExpectedValue = math.MaxInt64 },
		func(m *Submission) { m.Spec.EstimatedDurationMS = new(Milliseconds(math.MaxInt64)) },
		func(m *Submission) { m.Spec.Submitter = "another" },
		func(m *Submission) { m.Spec.EstimatedUsage = Usage{} },
		func(m *Submission) { m.Spec.Payload = a.Spec.Payload },
		func(m *Submission) { m.Spec.Payload = BatchPayload{} },
		func(m *Submission) { m.Spec.WorkKey = a.Spec.WorkKey; m.WorkKey = a.WorkKey },
	} {
		m := z
		change(&m)
		b.Members[1] = m
		if _, err := b.Spec(); err == nil {
			t.Fatal(m)
		}
	}
	z.Spec.EstimatedDurationMS = nil
	b.Members[1] = z
	if s, err = b.Spec(); err != nil || s.EstimatedDurationMS != nil {
		t.Fatal(s, err)
	}
}

func TestDispatchRefreshIdentity(t *testing.T) {
	a, z := dispatchMember("a", 2), dispatchMember("z", 1)
	for i, m := range []*Submission{&a, &z} {
		m.Spec.TaskType = TaskMetadata
		m.Spec.Group = GroupRefresh
		m.Spec.Payload = MetadataPayload{ProjectIDs: []ProjectID{ProjectID(2 - i)}}
		m.Estimate.Inputs = ScanEstimateInputs{Follow: &FollowHistory{Band: 2}}
	}
	b := DispatchBatch{Key: "batch/meta", Members: []Submission{a}}
	if !b.CanAppend(z.Spec, z.Estimate) || b.CanAppend(z.Spec, Estimate{}) || b.CanAppend(z.Spec, Estimate{Inputs: ScanEstimateInputs{Follow: &FollowHistory{Band: 1}}}) {
		t.Fatal("band mismatch")
	}
	b.Members = append(b.Members, z)
	s, err := b.Spec()
	if err != nil || s.Payload.(MetadataPayload).ProjectIDs[0] != 1 {
		t.Fatal(s, err)
	}
	for _, p := range []MetadataPayload{{ProjectIDs: []ProjectID{1}, RecoveryRef: new(RecoveryRef("save"))}, {ProjectIDs: []ProjectID{1}, CollectAvatar: true}} {
		z.Spec.Payload = p
		b.Members[1] = z
		if b.CanAppend(z.Spec, z.Estimate) {
			t.Fatal(p)
		}
		if _, err = b.Spec(); err == nil {
			t.Fatal(p)
		}
	}
}

type dispatchFixture struct {
	Repository
	BatchStore
	members []Submission
	pages   []ResultPage
	calls   int
	events  []InboxEvent
}

func (f *dispatchFixture) DispatchMembers(context.Context, WorkKey) ([]Submission, error) {
	return f.members, nil
}
func (f *dispatchFixture) ReadResult(context.Context, ResultRef, *Cursor, int) (ResultPage, error) {
	if f.calls >= len(f.pages) {
		return ResultPage{}, errors.New("missing page")
	}
	p := f.pages[f.calls]
	f.calls++
	return p, nil
}
func (f *dispatchFixture) ApplyMembers(_ context.Context, ev []InboxEvent, _ []MetadataResult, _ []*CollectionResult, _ []TaskType, _ time.Time) error {
	f.events = append(f.events, ev...)
	return nil
}
func (f *dispatchFixture) FinishDispatch(context.Context, InboxEvent, time.Time) error { return nil }

func TestDispatchValidatesBeforeApplying(t *testing.T) {
	a, z := dispatchMember("a", 1), dispatchMember("z", 2)
	f := &dispatchFixture{members: []Submission{a, z}}
	e := Engine{Results: f, Store: f}
	event := InboxEvent{TaskID: "parent", Group: GroupArchive, TaskStatus: TaskSucceeded, ResultRef: new(ResultRef("page"))}
	first := ItemResult{Key: "a", ProjectID: 1, Result: &CollectionResult{ProjectID: 1}}
	second := ItemResult{Key: "z", ProjectID: 2, ErrorCode: "unavailable"}
	page := func(rs ...ItemResult) ResultPage { return ResultPage{TaskID: "parent", Version: 1, Results: rs} }
	next := page(first)
	next.NextCursor = new(Cursor("2"))
	loop := page(second)
	loop.NextCursor = next.NextCursor
	empty := next
	empty.NextCursor = new(Cursor(""))
	invalid := page(second, first)
	invalid.Collection = &CollectionResult{}
	for i, pages := range [][]ResultPage{
		nil, {{}}, {page()}, {page(first)}, {page(first, first)}, {page(first, second, ItemResult{Key: "another"})}, {next, loop}, {next}, {empty}, {invalid},
		{page(first, ItemResult{Key: "z", ProjectID: 3, ErrorCode: "mismatch"})},
		{page(first, ItemResult{Key: "z", ProjectID: 2})},
		{page(first, ItemResult{Key: "z", ProjectID: 2, Result: &CollectionResult{ProjectID: 3}})},
		{page(first, ItemResult{Key: "z", ProjectID: 2, ErrorCode: "oops", Measured: &ItemUsage{Duration: -1}})},
		{page(first, ItemResult{Key: "other", ProjectID: 2, ErrorCode: "oops"})},
		{{TaskID: "parent", Version: 1, Items: []MetadataResult{{ProjectID: 1}, {ProjectID: 1}}}},
	} {
		f.pages = pages
		f.calls = 0
		if ok, err := e.applyDispatch(t.Context(), event, time.Now()); ok || err == nil || len(f.events) != 0 {
			t.Fatal(i, err, f.events)
		}
	}
	f.calls = 0
	f.pages = []ResultPage{next, page(second)}
	if ok, err := e.applyDispatch(t.Context(), event, time.Now()); !ok || err != nil || len(f.events) != 2 || f.events[1].TaskStatus != TaskFailed {
		t.Fatal(f.events, err)
	}
	event.ResultRef = nil
	if _, err := e.applyDispatch(t.Context(), event, time.Now()); err == nil {
		t.Fatal("missing reference")
	}
	event.TaskStatus = TaskFailed
	f.members[0].AppliedAt = new(time.Now())
	f.events = nil
	if ok, err := e.applyDispatch(t.Context(), event, time.Now()); !ok || err != nil || len(f.events) != 1 || f.events[0].TaskID != *z.TaskID {
		t.Fatal(f.events, err)
	}
}
