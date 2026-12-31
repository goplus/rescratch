package executor

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// 本文件定义 Discovery 与 Executor 之间的中性任务参数和逐项结果契约。
// 发现侧与执行侧各自保留业务模型，只在 HTTP 边界转换到这里的传输类型。

type ProjectID int64
type TaskID string
type ObservationRef string
type RecoveryRef string
type ResultRef string
type ReceiptRef string
type VersionID string
type VersionKey string
type AssetMD5Ext string
type CommentID int64
type Cursor string // 不透明位置，仅原样保存和传回，不解析或自增。
type ErrorCode string
type Count int64
type FactsVersion int64

// Valid 检查 64 位小写十六进制的源码指纹。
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

type RepairReason string

const (
	RepairMissing     RepairReason = "missing"
	RepairBadHash     RepairReason = "bad_hash"
	RepairLost        RepairReason = "lost"
	RepairTimeout     RepairReason = "timeout"
	RepairServerError RepairReason = "server_error"
)

func (r RepairReason) Valid() bool {
	switch r {
	case RepairMissing, RepairBadHash, RepairLost, RepairTimeout, RepairServerError:
		return true
	}
	return false
}

type CommentStream string

const RootComments CommentStream = "roots"

// 四类任务的参数。字段名和类型与既有 JSON 传输格式保持一致。

type MetadataPayload struct {
	CollectAvatar bool         `json:",omitempty"`
	Range         *IDRange     // 与 ProjectIDs 二选一；只有批量任务使用范围。
	ProjectIDs    []ProjectID  // 按升序去重的作品 ID，复访时仅含一个作品
	RecoveryRef   *RecoveryRef // 仅补存时复用的结果引用，重新获取时为空
}

type ArchivePayload struct {
	ProjectID   ProjectID    // 待归档的作品 ID
	VersionKey  VersionKey   // 已知版本指纹或 obs:<观察引用>。
	RecoveryRef *RecoveryRef // 可复用的归档结果引用，重新获取时为空
}

type CommentsPayload struct {
	ProjectID       ProjectID     // 所属作品 ID
	Stream          CommentStream // 评论流类型，当前仅支持主评论
	Cursor          *Cursor       // 本页读取位置，首页为空
	PageSize        Count         // 单页主评论数，固定为 40
	StopAtCommentID *CommentID    // 增量读取的旧边界，首次采集时为空
	RecoveryRef     *RecoveryRef  // 可复用的评论页引用，重新获取时为空
}

type AssetKind string

const (
	AssetProject AssetKind = "project"
	AssetAvatar  AssetKind = "avatar"
)

type AssetCollectPayload struct {
	Kind    AssetKind
	Project *RepairPayload `json:",omitempty"`
	Avatar  *AvatarPayload `json:",omitempty"`
}

type RepairPayload struct {
	ProjectID   ProjectID    // 引用缺失素材的作品 ID
	VersionKey  VersionKey   // 缺失素材所属的版本标识
	AssetMD5Ext AssetMD5Ext  // 待修复文件的 MD5 和扩展名
	RecoveryRef *RecoveryRef // 可复用的文件引用，重新获取时为空
}

// 逐项结果。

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

type AvatarPayload struct {
	ProjectID ProjectID
	UserID    int64
	Username  string
}

type MetadataResult struct {
	Usage          *ItemUsage      `json:",omitempty"`
	Avatar         *AvatarPayload  `json:",omitempty"`
	ModifiedAt     *time.Time      // 本次元数据的上游修改时间，未取得时为空
	Snapshot       *Observation    // 已保存的指标快照，仅保存索引时为空
	SharedAt       *time.Time      // 作品公开时间，缺测时为空
	ProjectID      ProjectID       // 本条结果对应的作品 ID
	ObservedAt     *time.Time      // 实际观察时间，未取得观察结果时可为空
	Outcome        Outcome         // 作品的访问和保存结果
	ObservationRef *ObservationRef // 本次观察的凭证，保存失败时也须保留
	ReceiptRef     *ReceiptRef     // 保存回执引用，保存成功时必填
	RecoveryRef    *RecoveryRef    // 可用于补存的结果引用，缺失时须重新获取
	ErrorCode      *ErrorCode      // 单个作品的失败原因，保存失败时必填
	IndexedNew     *bool           // 是否新增索引，未确认保存时为空
	Changed        *bool           // 与前值相比是否变化，无法比较时为空
	RetryAt        *time.Time      // 该作品允许重试的最早时间，空表示无额外冷却
}

// BatchItem 的标识由领取时的目标代次确定，允许同一作品有多个素材。
type BatchItem struct {
	Key      string
	Archive  *ArchivePayload      `json:",omitempty"`
	Comments *CommentsPayload     `json:",omitempty"`
	Asset    *AssetCollectPayload `json:",omitempty"`
}
type BatchPayload struct{ Batch []BatchItem }

// ItemUsage 供 Discovery 更新单项估值。Core 仅使用整张任务的实际消耗结算。
type ItemUsage struct {
	Requests, Download, Upload, WorkerMS, DurationMS int64
}
type ItemResult struct {
	Usage     *ItemUsage `json:",omitempty"`
	Key       string
	ProjectID ProjectID
	Result    *CollectionResult
	ErrorCode string `json:",omitempty"`
}
type ResultPage struct {
	Results    []ItemResult      `json:",omitempty"`
	Collection *CollectionResult // 归档、主评论或文件修复的单目标结果
	Version    FactsVersion      // 逐项结果格式版本
	TaskID     TaskID            // 整页结果所属的 Core 任务 ID
	Items      []MetadataResult  // 本页的逐项元数据结果
	NextCursor *Cursor           // 下一页读取位置，末页为空
}

type CollectionResult struct {
	AvatarUserID int64          `json:",omitempty"`
	ProjectID    ProjectID      // 与原单核对的作品
	Receipt      *ReceiptRef    // 已保存凭证
	Recovery     *RecoveryRef   // 可补存的原始结果
	Archive      *ArchiveResult // 归档版本及缺件
	Comments     *CommentPage   // 可见主评论页
	Repair       *RepairResult  // 单文件校验结果
}

type ArchiveResult struct {
	OnDemand bool                         `json:",omitempty"` // 已归档源码，外部素材按需校验
	Version  VersionID                    // 实际源码指纹
	Complete bool                         // 源码和引用文件均已保存
	Missing  []AssetMD5Ext                // 仍缺失的去重前清单
	Errors   map[AssetMD5Ext]RepairReason // 每个缺件的已知失败原因
}

type RepairResult struct {
	Asset      AssetMD5Ext       // 本次核验的文件
	Stored     *bool             // Archive 已持久化并返回有效回执
	Verified   *bool             // 未取得校验结论时为空
	Reason     RepairReason      // 失败后下轮采用的原因
	References []RepairReference // 本次已逐版本核验的引用
}

type RepairReference struct {
	ProjectID ProjectID `json:"project_id"`
	VersionID VersionID `json:"version_id"`
	Resolved  bool      `json:"resolved"`
}

type CommentPage struct {
	SampledAt time.Time  // 原始采样时间
	Read      Count      // 读取的主评论数
	Added     Count      // 首次保存条数
	Duplicate Count      // 已保存条数
	Skipped   Count      // 跳过条数
	Head      *CommentID // 首页最新可见主评论
	Next      *Cursor    // 后续位置
	Finished  bool       // 已到末尾或原边界
	Stop      string     // 停止原因 more、end 或 boundary
}

// ValidateResults 校验逐项元数据结果覆盖全部作品且凭证完整。
func ValidateResults(ids []ProjectID, items []MetadataResult) error {
	if len(ids) != len(items) {
		return fmt.Errorf("incomplete result items")
	}
	wanted := make(map[ProjectID]bool, len(ids))
	for _, id := range ids {
		wanted[id] = true
	}
	for _, item := range items {
		if !wanted[item.ProjectID] {
			return fmt.Errorf("duplicate or out-of-range result")
		}
		delete(wanted, item.ProjectID)
		if a := item.Avatar; a != nil && (a.ProjectID != item.ProjectID || a.UserID <= 0 || strings.TrimSpace(a.Username) == "" || (item.Outcome != OutcomeSaved && item.Outcome != OutcomeUnchanged)) {
			return fmt.Errorf("invalid avatar observation")
		}
		switch item.Outcome {
		case OutcomeSaved, OutcomeUnchanged:
			if item.ObservedAt == nil || item.ObservedAt.IsZero() || item.ObservationRef == nil || *item.ObservationRef == "" || item.ReceiptRef == nil || *item.ReceiptRef == "" || (item.IndexedNew == nil && item.Snapshot == nil) {
				return fmt.Errorf("saved result lacks observation or receipt")
			}
		case OutcomeSaveFailed:
			if item.ObservedAt == nil || item.ObservedAt.IsZero() || item.ObservationRef == nil || *item.ObservationRef == "" || item.ErrorCode == nil || *item.ErrorCode == "" {
				return fmt.Errorf("save failure lacks observation evidence")
			}
		case OutcomeInaccessible:
			if item.ObservedAt == nil || item.ObservedAt.IsZero() {
				return fmt.Errorf("inaccessible result lacks observation time")
			}
		case OutcomeUnknown:
		default:
			return fmt.Errorf("invalid metadata result outcome")
		}
		if item.Snapshot != nil {
			if item.ObservedAt == nil || !item.Snapshot.ObservedAt.Equal(*item.ObservedAt) || item.Snapshot.ObservationID <= 0 {
				return fmt.Errorf("invalid metadata snapshot")
			}
			for _, v := range item.Snapshot.Values() {
				if v != nil && *v < 0 {
					return fmt.Errorf("negative metadata metric")
				}
			}
		}
		if item.RecoveryRef != nil && *item.RecoveryRef == "" {
			return fmt.Errorf("empty recovery reference")
		}
	}
	return nil
}
