package discovery

import (
	"math"
	"time"
)

type CollectionDefaults struct {
	Archive         float64                  // 完整归档成功率
	InitialMean     float64                  // 首次每页新增量
	IncrementalMean float64                  // 增量每页新增量
	SaveRate        float64                  // 整页保存率
	Repair          map[RepairReason]float64 // 文件级原因对应的初始成功率
}

type CollectionInputs struct {
	Incremental bool          // 已有完整版本或已完成首次评论覆盖
	Reason      RepairReason  // 提交前确认的文件级错误
	Round       RepairRound   // 实际文件修复的轮次
	Page        Count         // 本轮主评论页次
	Confirmed   Count         // 同类已确认任务数
	Success     Count         // 同类成功任务数
	Total       Count         // 整体或同原因已确认任务数
	Saved       Count         // 整体或同原因成功任务数
	Added       Count         // 成功页新增总数
	Growth      Count         // 完整增量时段的新增总数
	Days        float64       // 完整增量覆盖天数
	Elapsed     float64       // 上次覆盖至本轮首页的间隔天数
	Previous    Count         // 本轮之前各页累计新增数
	Mean        float64       // 页均新增
	Rate        float64       // 整体成功率或整页保存率
	Value       float64       // 取整前收益
	Usage       UsageEstimate // 四维估计和样本依据
	Duration    DurationBasis // 执行耗时样本和中位数
	Extension   string        // 修复文件扩展名
	History     *UsageHistory `json:"-"` // 同一时点的增量统计结果
	Samples     []UsageSample `json:"-"` // 本轮计算临时使用的历史单
	SaveOnly    bool          // 仅补存，不增加收益和样本
}

func (CollectionInputs) estimateInputs() {}

func (i *CollectionInputs) Resources(g Group, now time.Time, defaults UsageDefault) error {
	mode := ExecutionFetch
	if i.SaveOnly {
		mode = ExecutionSave
	}
	var err error
	i.Usage, i.Duration, err = estimateResources(ScanInput{
		Mode:    mode,
		AsOf:    now,
		Objects: 1,
		Samples: i.Samples,
		History: i.History,
	}, g, defaults)
	return err
}

func (i *CollectionInputs) Expected(g Group, cold CollectionDefaults) ExpectedValue {
	if i.SaveOnly {
		i.Value = 0
		return 0
	}
	if g == GroupComments {
		i.Mean = cold.InitialMean
		if i.Incremental {
			i.Mean = cold.IncrementalMean
		}
		i.Rate = cold.SaveRate
		if i.Confirmed > 0 {
			i.Rate = float64(i.Success) / float64(i.Confirmed)
		}
		if i.Success > 0 {
			i.Mean = float64(i.Added) / float64(i.Success)
		}
		n := i.Mean
		if i.Incremental && i.Days > 0 {
			n = min(40, max(0, float64(i.Growth)/i.Days*i.Elapsed-float64(i.Previous)))
		}
		i.Value = n * i.Rate
	} else {
		i.Rate = cold.Archive
		if g == GroupRepair {
			i.Rate = cold.Repair[i.Reason]
		}
		if i.Total > 0 {
			i.Rate = float64(i.Saved) / float64(i.Total)
		}
		i.Value = (float64(i.Success) + 100*i.Rate) / (float64(i.Confirmed) + 100)
	}
	return ExpectedValue(math.Round(i.Value * 1000))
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

// SourceReady indicates that no additional collection work is required.
func (a ArchiveResult) SourceReady() bool {
	return a.Complete != a.OnDemand && len(a.Missing) == 0 && a.Version.Valid()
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

// Advance 只接收已保存页。覆盖时间始终取首页采样时间。
func (c CommentsCheckpoint) Advance(p CommentPage) (CommentsCheckpoint, error) {
	more := p.Stop == "more"
	if p.Read < 0 || p.Read > 40 || p.Added < 0 || p.Added > p.Read || p.Duplicate < 0 || p.Duplicate > p.Read-p.Added || p.Skipped != p.Read-p.Added-p.Duplicate ||
		p.SampledAt.IsZero() || p.Finished == more || more != (p.Next != nil) || more && (*p.Next == "" || c.NextCursor != nil && *p.Next == *c.NextCursor) ||
		!more && p.Stop != "end" && (p.Stop != "boundary" || c.StopAtCommentID == nil) {
		return c, ErrConflict
	}
	if c.NextCursor == nil {
		if p.Head == nil && p.Read != p.Skipped || p.Head != nil && (p.Read == 0 || *p.Head <= 0) || c.CoveredAt != nil && !p.SampledAt.After(*c.CoveredAt) {
			return c, ErrConflict
		}
		c.StartedAt = &p.SampledAt
		c.HeadID = p.Head
	} else if c.StartedAt == nil || p.SampledAt.Before(*c.StartedAt) {
		return c, ErrConflict
	}
	c.AddedSoFar += p.Added
	c.NextCursor = p.Next
	c.Finished = p.Finished
	if more {
		c.PageNo++
		return c, nil
	}
	return CommentsCheckpoint{
		Stream:          RootComments,
		PageNo:          1,
		Finished:        true,
		CoveredAt:       c.StartedAt,
		StopAtCommentID: c.HeadID,
	}, nil
}

func CommentInterval(added Count, days float64) time.Duration {
	if days <= 0 {
		return 24 * time.Hour
	}
	if added == 0 {
		return 7 * 24 * time.Hour
	}
	return time.Duration(min(168, max(1, 480*days/float64(added))) * float64(time.Hour))
}
