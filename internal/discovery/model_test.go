package discovery_test

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/goplus/rescratch/internal/discovery"
)

func TestAvatarItemKey(t *testing.T) {
	if !discovery.ItemKey("avatar:22").ValidFor(discovery.TaskRepair) {
		t.Fatal("valid avatar key rejected")
	}
	for _, key := range []discovery.ItemKey{"avatar:0", "avatar:-1", "avatar:022", "avatar:+22", "avatar:"} {
		if key.ValidFor(discovery.TaskRepair) {
			t.Errorf("accepted invalid avatar key %q", key)
		}
	}
}

func TestTaskBindings(t *testing.T) {
	bindings := map[discovery.Group]discovery.TaskType{
		discovery.GroupDiscovery: discovery.TaskMetadata,
		discovery.GroupRefresh:   discovery.TaskMetadata,
		discovery.GroupRescan:    discovery.TaskMetadata,
		discovery.GroupArchive:   discovery.TaskArchive,
		discovery.GroupComments:  discovery.TaskComments,
		discovery.GroupRepair:    discovery.TaskRepair,
	}
	for group, want := range bindings {
		got, valid := group.TaskType()
		if !valid || got != want || !got.Valid() {
			t.Errorf("%s = %s, %v", group, got, valid)
		}
	}
	if _, valid := discovery.Group("unknown").TaskType(); valid {
		t.Error("unknown group accepted")
	}
	if discovery.TaskType("metadata").Valid() {
		t.Error("abbreviated task type accepted")
	}
}

func TestLegalStates(t *testing.T) {
	for _, s := range []discovery.TargetStatus{discovery.TargetActive, discovery.TargetUngraded, discovery.TargetDone, discovery.TargetBlocked} {
		if !s.Valid() {
			t.Errorf("invalid target status %s", s)
		}
	}
	for _, s := range []discovery.Outcome{discovery.OutcomeSaved, discovery.OutcomeUnchanged, discovery.OutcomeInaccessible, discovery.OutcomeUnknown, discovery.OutcomeSaveFailed, discovery.OutcomeRejected, discovery.OutcomeSuperseded} {
		if !s.Valid() {
			t.Errorf("invalid outcome %s", s)
		}
	}
	for _, s := range []discovery.PendingReason{discovery.PendingRejected, discovery.PendingInaccessible, discovery.PendingUnknown, discovery.PendingSaveFailed} {
		if !s.Valid() {
			t.Errorf("invalid pending reason %s", s)
		}
	}
	for _, s := range []discovery.TerminalStatus{discovery.TaskSucceeded, discovery.TaskFailed, discovery.TaskCancelled, discovery.TaskExpired} {
		if !s.Valid() {
			t.Errorf("invalid terminal status %s", s)
		}
	}
	for _, s := range []discovery.RepairReason{discovery.RepairMissing, discovery.RepairBadHash, discovery.RepairLost, discovery.RepairTimeout, discovery.RepairServerError} {
		if !s.Valid() {
			t.Errorf("invalid repair reason %s", s)
		}
	}
	if discovery.TargetStatus("").Valid() || discovery.Outcome("pending").Valid() || discovery.PendingReason("saved").Valid() || discovery.TerminalStatus("running").Valid() || discovery.RepairReason("not_found").Valid() {
		t.Error("unknown state accepted")
	}
	for _, h := range []discovery.Heat{0, 1, 2, 3, 4, 5, 6} {
		if h.Valid() != (h >= 1 && h <= 5) {
			t.Errorf("heat %d validation", h)
		}
	}
}

func TestTaskItemIdentity(t *testing.T) {
	for _, tc := range []struct {
		task  discovery.TaskType
		key   discovery.ItemKey
		valid bool
	}{
		{
			discovery.TaskMetadata,
			"",
			true,
		},
		{
			discovery.TaskMetadata,
			"metrics",
			false,
		},
		{
			discovery.TaskArchive,
			"check",
			true,
		},
		{
			discovery.TaskArchive,
			discovery.ItemKey("sha256:" + strings.Repeat("a", 64)),
			true,
		},
		{
			discovery.TaskArchive,
			discovery.ItemKey("sha256:" + strings.Repeat("G", 64)),
			false,
		},
		{
			discovery.TaskArchive,
			"sha256:short",
			false,
		},
		{
			discovery.TaskComments,
			"roots",
			true,
		},
		{
			discovery.TaskComments,
			"replies",
			false,
		},
		{
			discovery.TaskRepair,
			"",
			false,
		},
		{
			discovery.TaskRepair,
			"version-and-file",
			false,
		}, {discovery.TaskRepair, discovery.RepairItem(discovery.VersionID(strings.Repeat("a", 64)), "file.svg"), true},
		{
			"invalid",
			"",
			false,
		},
	} {
		if got := tc.key.ValidFor(tc.task); got != tc.valid {
			t.Errorf("%s/%s valid=%v", tc.task, tc.key, got)
		}
	}
}

func TestBoundedIDSets(t *testing.T) {
	for _, tc := range []struct {
		name  string
		set   discovery.IDSet
		valid bool
	}{
		{
			"one ID",
			discovery.IDSet{{
				Low:  1,
				High: 1,
			}},
			true,
		},
		{
			"disjoint",
			discovery.IDSet{
				{
					Low:  1,
					High: 3,
				},
				{
					Low:  5,
					High: 7,
				},
			},
			true,
		},
		{
			"adjacent",
			discovery.IDSet{
				{
					Low:  1,
					High: 3,
				},
				{
					Low:  4,
					High: 7,
				},
			},
			true,
		},
		{
			"empty",
			nil,
			false,
		},
		{
			"zero",
			discovery.IDSet{{
				Low:  0,
				High: 1,
			}},
			false,
		},
		{
			"reversed",
			discovery.IDSet{{
				Low:  2,
				High: 1,
			}},
			false,
		},
		{
			"unsorted",
			discovery.IDSet{
				{
					Low:  5,
					High: 6,
				},
				{
					Low:  1,
					High: 3,
				},
			},
			false,
		},
		{
			"overlap at closed endpoint",
			discovery.IDSet{
				{
					Low:  1,
					High: 3,
				},
				{
					Low:  3,
					High: 4,
				},
			},
			false,
		},
		{
			"upper overflow",
			discovery.IDSet{{
				Low:  1,
				High: math.MaxInt64,
			}},
			false,
		},
		{
			"largest bounded",
			discovery.IDSet{{
				Low:  math.MaxInt64 - 1,
				High: math.MaxInt64 - 1,
			}},
			true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.set.Validate(); (err == nil) != tc.valid {
				t.Fatalf("Validate() = %v", err)
			}
		})
	}
}

func TestUsageMissingAndZero(t *testing.T) {
	var missing discovery.Usage
	if err := missing.Validate(); err != nil || missing.Complete() {
		t.Fatalf("missing usage: %v", err)
	}
	zero := discovery.RequestCount(0)
	actual := discovery.Usage{HTTPRequests: &zero}
	if err := actual.Validate(); err != nil || actual.Complete() {
		t.Fatalf("partial actual usage: %v", err)
	}
	if actual.HTTPRequests == nil || *actual.HTTPRequests != 0 || actual.DownloadBytes != nil {
		t.Fatal("missing and zero conflated")
	}
	for _, u := range []discovery.Usage{
		{HTTPRequests: ptr(discovery.RequestCount(-1))},
		{DownloadBytes: ptr(discovery.ByteCount(-1))},
		{UploadBytes: ptr(discovery.ByteCount(-1))},
		{WorkerMS: ptr(discovery.Milliseconds(-1))},
	} {
		if err := u.Validate(); err == nil {
			t.Error("negative usage accepted")
		}
	}
}

func TestTaskSpecValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*discovery.TaskSpec)
	}{
		{
			"missing submitter",
			func(s *discovery.TaskSpec) { s.Submitter = "" },
		},
		{
			"missing key",
			func(s *discovery.TaskSpec) { s.WorkKey = "" },
		},
		{
			"unknown group",
			func(s *discovery.TaskSpec) { s.Group = "unknown" },
		},
		{
			"wrong binding",
			func(s *discovery.TaskSpec) { s.Group = discovery.GroupArchive },
		},
		{
			"missing payload",
			func(s *discovery.TaskSpec) { s.Payload = nil },
		},
		{
			"typed nil",
			func(s *discovery.TaskSpec) { s.Payload = (*discovery.MetadataPayload)(nil) },
		},
		{
			"no selector",
			func(s *discovery.TaskSpec) { s.Payload = discovery.MetadataPayload{} },
		},
		{
			"two selectors",
			func(s *discovery.TaskSpec) {
				s.Payload = discovery.MetadataPayload{
					Range: &discovery.IDRange{
						Low:  1,
						High: 2,
					},
					ProjectIDs: []discovery.ProjectID{1},
				}
			},
		},
		{
			"bad range",
			func(s *discovery.TaskSpec) {
				s.Payload = discovery.MetadataPayload{Range: &discovery.IDRange{
					Low:  2,
					High: 1,
				}}
			},
		},
		{
			"duplicate IDs",
			func(s *discovery.TaskSpec) {
				s.Payload = discovery.MetadataPayload{ProjectIDs: []discovery.ProjectID{1, 1}}
			},
		},
		{
			"nonpositive ID",
			func(s *discovery.TaskSpec) {
				s.Payload = discovery.MetadataPayload{ProjectIDs: []discovery.ProjectID{0}}
			},
		},
		{
			"wrong payload",
			func(s *discovery.TaskSpec) {
				s.Payload = discovery.ArchivePayload{
					ProjectID:  1,
					VersionKey: "obs:1",
				}
			},
		},
		{
			"refresh range",
			func(s *discovery.TaskSpec) { s.Group = discovery.GroupRefresh },
		},
		{
			"negative value",
			func(s *discovery.TaskSpec) { s.ExpectedValue = -1 },
		},
		{
			"unknown estimate",
			func(s *discovery.TaskSpec) { s.EstimatedUsage.UploadBytes = nil },
		},
		{
			"negative estimate",
			func(s *discovery.TaskSpec) { s.EstimatedUsage.UploadBytes = ptr(discovery.ByteCount(-1)) },
		},
		{
			"zero duration",
			func(s *discovery.TaskSpec) { s.EstimatedDurationMS = ptr(discovery.Milliseconds(0)) },
		},
		{
			"missing time",
			func(s *discovery.TaskSpec) { s.EligibleAt = time.Time{} },
		},
		{
			"early due",
			func(s *discovery.TaskSpec) { s.DueAt = ptr(s.EligibleAt.Add(-time.Second)) },
		},
		{
			"expired at eligible",
			func(s *discovery.TaskSpec) { s.ExpiresAt = &s.EligibleAt },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := validSpec()
			tc.change(&s)
			if err := s.Validate(); err == nil {
				t.Fatal("invalid spec accepted")
			}
		})
	}
	for _, tc := range []struct {
		group   discovery.Group
		payload discovery.Payload
	}{
		{
			discovery.GroupDiscovery,
			discovery.MetadataPayload{Range: &discovery.IDRange{
				Low:  1,
				High: 1000,
			}},
		},
		{
			discovery.GroupRefresh,
			discovery.MetadataPayload{ProjectIDs: []discovery.ProjectID{1}},
		},
		{
			discovery.GroupRescan,
			discovery.MetadataPayload{ProjectIDs: []discovery.ProjectID{1, 3}},
		},
		{
			discovery.GroupArchive,
			discovery.ArchivePayload{
				ProjectID:  1,
				VersionKey: "obs:1",
			},
		},
		{
			discovery.GroupComments,
			discovery.CommentsPayload{
				ProjectID: 1,
				Stream:    discovery.RootComments,
				PageSize:  40,
			},
		},
		{
			discovery.GroupRepair,
			discovery.RepairPayload{
				ProjectID:   1,
				VersionKey:  "version",
				AssetMD5Ext: "file.svg",
			},
		},
	} {
		s := validSpec()
		s.Group = tc.group
		s.TaskType, _ = tc.group.TaskType()
		s.Payload = tc.payload
		if err := s.Validate(); err != nil {
			t.Errorf("%s: %v", s.Group, err)
		}
	}
	for _, payload := range []discovery.Payload{discovery.ArchivePayload{}, discovery.CommentsPayload{}, discovery.RepairPayload{}} {
		s := validSpec()
		s.Payload = payload
		if err := s.Validate(); err == nil {
			t.Error("empty payload accepted")
		}
	}
}

func TestNullableProgress(t *testing.T) {
	var target discovery.Target
	var submission discovery.Submission
	var cursor discovery.EventCursor
	if target.LastObservedAt != nil || target.LastSuccessAt != nil || target.ObservedModifiedAt != nil || submission.TaskID != nil || submission.ActualUsage != nil || cursor.NextCursor != nil {
		t.Fatal("unknown facts must remain absent")
	}
	for _, checkpoint := range []discovery.Checkpoint{discovery.ArchiveCheckpoint{}, discovery.CommentsCheckpoint{}, discovery.RepairCheckpoint{}} {
		target.Checkpoint = checkpoint
		if target.Checkpoint == nil {
			t.Fatal("checkpoint lost")
		}
	}
	submission.Estimate.Inputs = discovery.ScanEstimateInputs{}
}

func validSpec() discovery.TaskSpec {
	return discovery.TaskSpec{
		Submitter: "scratch",
		WorkKey:   "index:v1:1-1000:1",
		TaskType:  discovery.TaskMetadata,
		Group:     discovery.GroupDiscovery,
		Payload: discovery.MetadataPayload{Range: &discovery.IDRange{
			Low:  1,
			High: 1000,
		}},
		ExpectedValue: 200,
		EstimatedUsage: discovery.Usage{
			HTTPRequests:  ptr(discovery.RequestCount(1000)),
			DownloadBytes: ptr(discovery.ByteCount(4096000)),
			UploadBytes:   ptr(discovery.ByteCount(0)),
			WorkerMS:      ptr(discovery.Milliseconds(240000)),
		},
		EligibleAt: time.Date(2026, 12, 18, 2, 0, 0, 0, time.UTC),
	}
}

func ptr[T any](value T) *T { return &value }

func TestExplicitProjectIDUpperBound(t *testing.T) {
	s := validSpec()
	s.Payload = discovery.MetadataPayload{ProjectIDs: []discovery.ProjectID{math.MaxInt64 - 1}}
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	s.Payload = discovery.MetadataPayload{ProjectIDs: []discovery.ProjectID{math.MaxInt64}}
	if s.Validate() == nil {
		t.Fatal("accepted overflowing upper bound")
	}
}
