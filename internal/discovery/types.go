// Package discovery 定义 Scratch 发现侧领域模型；数据库约束由 migrations/033_discovery.sql 维护。
// JSON 编解码和外部协议校验留在适配边界，本包不依赖 Core、Archive 或数据库驱动。
package discovery

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

type ProjectID int64
type RangeID int64
type TargetID int64
type SetID int64
type TaskID string
type EventID string
type SubscriptionID string
type WorkKey string
type Submitter string
type DedupeKey string
type ItemKey string
type Generation int64
type Revision int64
type FactsVersion int64
type RetryRound int32
type RescanRound int32
type RepairRound int32
type ObservationRef string
type RecoveryRef string
type ResultRef string
type ReceiptRef string
type VersionID string
type VersionKey string
type AssetMD5Ext string
type CommentID int64
type Cursor string // 不透明位置，仅原样保存和传回，不解析或自增。
type RuleVersion string
type ErrorCode string
type RejectionReason string
type Count int64
type ExpectedValue int64
type ValueScale int64
type Probability float64
type RequestCount int64
type ByteCount int64
type Milliseconds int64

type TaskType string

const (
	TaskMetadata TaskType = "scratch.project.metadata.v1"
	TaskArchive  TaskType = "scratch.project.archive.v1"
	TaskComments TaskType = "scratch.comments.page.v1"
	TaskRepair   TaskType = "scratch.asset.collect.v2"
)

func (t TaskType) Valid() bool {
	switch t {
	case TaskMetadata, TaskArchive, TaskComments, TaskRepair:
		return true
	}
	return false
}

type Group string

const (
	GroupDiscovery Group = "scratch-discovery"
	GroupRefresh   Group = "scratch-refresh"
	GroupRescan    Group = "scratch-rescan"
	GroupArchive   Group = "scratch-archive"
	GroupComments  Group = "scratch-comments"
	GroupRepair    Group = "scratch-repair"
)

func (g Group) TaskType() (TaskType, bool) {
	switch g {
	case GroupDiscovery, GroupRefresh, GroupRescan:
		return TaskMetadata, true
	case GroupArchive:
		return TaskArchive, true
	case GroupComments:
		return TaskComments, true
	case GroupRepair:
		return TaskRepair, true
	}
	return "", false
}

type TargetStatus string

const (
	TargetActive   TargetStatus = "active"
	TargetUngraded TargetStatus = "ungraded"
	TargetDone     TargetStatus = "done"
	TargetBlocked  TargetStatus = "blocked"
)

func (s TargetStatus) Valid() bool {
	switch s {
	case TargetActive, TargetUngraded, TargetDone, TargetBlocked:
		return true
	}
	return false
}

type Outcome string

const (
	OutcomeSaved        Outcome = "saved"
	OutcomeUnchanged    Outcome = "unchanged"
	OutcomeInaccessible Outcome = "inaccessible"
	OutcomeUnknown      Outcome = "unknown"
	OutcomeSaveFailed   Outcome = "save_failed"
	OutcomeRejected     Outcome = "rejected"
	OutcomeSuperseded   Outcome = "superseded"
)

func (o Outcome) Valid() bool {
	switch o {
	case OutcomeSaved, OutcomeUnchanged, OutcomeInaccessible, OutcomeUnknown, OutcomeSaveFailed, OutcomeRejected, OutcomeSuperseded:
		return true
	}
	return false
}

type PendingReason string

const (
	PendingRejected     PendingReason = "rejected"
	PendingInaccessible PendingReason = "inaccessible"
	PendingUnknown      PendingReason = "unknown"
	PendingSaveFailed   PendingReason = "save_failed"
)

func (r PendingReason) Valid() bool {
	switch r {
	case PendingRejected, PendingInaccessible, PendingUnknown, PendingSaveFailed:
		return true
	}
	return false
}

type TerminalStatus string

const (
	TaskSucceeded TerminalStatus = "succeeded"
	TaskFailed    TerminalStatus = "failed"
	TaskCancelled TerminalStatus = "cancelled"
	TaskExpired   TerminalStatus = "expired"
)

func (s TerminalStatus) Valid() bool {
	switch s {
	case TaskSucceeded, TaskFailed, TaskCancelled, TaskExpired:
		return true
	}
	return false
}

type Heat int16

func (h Heat) Valid() bool { return h >= 1 && h <= 5 }

const (
	MetadataItem     ItemKey = ""
	ArchiveCheckItem ItemKey = "check"
	RootCommentsItem ItemKey = "roots"
)

// RepairItem 以源码指纹和文件名标识作品内的一条引用。
func RepairItem(version VersionID, asset AssetMD5Ext) ItemKey {
	if !version.Valid() || asset == "" {
		return ""
	}
	return ItemKey(string(version) + ":" + string(asset))
}

func (k ItemKey) ValidFor(t TaskType) bool {
	switch t {
	case TaskMetadata:
		return k == MetadataItem
	case TaskArchive:
		return k == ArchiveCheckItem || (strings.HasPrefix(string(k), "sha256:") && VersionID(strings.TrimPrefix(string(k), "sha256:")).Valid())
	case TaskComments:
		return k == RootCommentsItem
	case TaskRepair:
		if raw, ok := strings.CutPrefix(string(k), "avatar:"); ok {
			id, err := strconv.ParseInt(raw, 10, 64)
			return err == nil && id > 0 && strconv.FormatInt(id, 10) == raw
		}
		version, asset, ok := strings.Cut(string(k), ":")
		return ok && RepairItem(VersionID(version), AssetMD5Ext(asset)) == k
	}
	return false
}

func (v VersionID) Valid() bool {
	if len(v) != 64 {
		return false
	}
	for _, c := range v {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// MaxBatchSize 限制一次首扫或补查可处理的作品数。
const MaxBatchSize = 1_000_000

// IDRange 是正整数闭区间；上界为 MaxInt64 时不能表示为有界 int8range。
type IDRange struct {
	Low  ProjectID // 区间内最小的作品 ID
	High ProjectID // 区间内最大的作品 ID，须能表示其后继值
}

func (r IDRange) Validate() error {
	if r.Low <= 0 || r.High < r.Low || r.High == ProjectID(math.MaxInt64) {
		return fmt.Errorf("invalid bounded project ID range")
	}
	return nil
}

// IDSet 对应 int8multirange；每段按闭区间表达，存储边界转换为左闭右开。
type IDSet []IDRange

func (s IDSet) Validate() error {
	if len(s) == 0 {
		return fmt.Errorf("empty project ID set")
	}
	for i, r := range s {
		if err := r.Validate(); err != nil {
			return err
		}
		if i > 0 && s[i-1].High >= r.Low {
			return fmt.Errorf("project ID set must be ordered and disjoint")
		}
	}
	return nil
}
