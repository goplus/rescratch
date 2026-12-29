package postgres

import (
	"encoding/json"
	"fmt"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

type usageJSON struct {
	HTTPRequests  *d.RequestCount `json:"http_requests,omitempty"`  // HTTP 请求次数，缺测时为空
	DownloadBytes *d.ByteCount    `json:"download_bytes,omitempty"` // 下载字节数，缺测时为空
	UploadBytes   *d.ByteCount    `json:"upload_bytes,omitempty"`   // 上传字节数，缺测时为空
	WorkerMS      *d.Milliseconds `json:"worker_ms,omitempty"`      // 各 Worker 的累计工作毫秒数，缺测时为空
}

func usageOut(u d.Usage) usageJSON {
	return usageJSON{
		u.HTTPRequests,
		u.DownloadBytes,
		u.UploadBytes,
		u.WorkerMS,
	}
}
func (u usageJSON) domain() d.Usage {
	return d.Usage{
		HTTPRequests:  u.HTTPRequests,
		DownloadBytes: u.DownloadBytes,
		UploadBytes:   u.UploadBytes,
		WorkerMS:      u.WorkerMS,
	}
}

type payloadJSON struct {
	BatchSize     int             `json:"batch_size,omitempty"`
	CollectAvatar bool            `json:"collect_avatar,omitempty"`
	AvatarUserID  int64           `json:"avatar_user_id,omitempty"`
	Username      string          `json:"username,omitempty"`
	ProjectID     d.ProjectID     `json:"project_id,omitempty"`         // 单目标作品
	VersionKey    d.VersionKey    `json:"version_key,omitempty"`        // 版本或原始观察
	Asset         d.AssetMD5Ext   `json:"asset_md5ext,omitempty"`       // 缺件标识
	Stream        d.CommentStream `json:"stream,omitempty"`             // 评论流
	Cursor        *d.Cursor       `json:"cursor,omitempty"`             // 本页起点
	PageSize      d.Count         `json:"page_size,omitempty"`          // 页容量
	Stop          *d.CommentID    `json:"stop_at_comment_id,omitempty"` // 增量边界
	StartID       *d.ProjectID    `json:"start_id,omitempty"`           // 首扫起始 ID，含下界
	EndID         *d.ProjectID    `json:"end_id,omitempty"`             // 首扫结束 ID，含上界
	ProjectIDs    []d.ProjectID   `json:"project_ids,omitempty"`        // 显式指定的作品 ID，与首扫区间互斥
	RecoveryRef   *d.RecoveryRef  `json:"recovery_ref,omitempty"`       // 补存引用，重新获取时省略
}

type specJSON struct {
	Submitter      d.Submitter     `json:"submitter"`                       // 提交方标识，限定工作键的唯一范围
	WorkKey        d.WorkKey       `json:"work_key"`                        // 同一工作重发时保持不变的键
	DedupeKey      *d.DedupeKey    `json:"dedupe_key,omitempty"`            // 允许跨任务复用结果时使用的业务键，空表示不共享
	TaskType       d.TaskType      `json:"task_type"`                       // 包含版本号的操作类型
	Group          d.Group         `json:"group"`                           // 调度组，须与任务类型匹配
	Payload        payloadJSON     `json:"payload"`                         // 与任务类型对应的不可变执行参数
	ExpectedValue  d.ExpectedValue `json:"expected_value"`                  // 按组内统一单位折算的预期收益
	EstimatedUsage usageJSON       `json:"estimated_usage"`                 // 本单预计消耗，提交时四维必须齐全
	Duration       *d.Milliseconds `json:"estimated_duration_ms,omitempty"` // 预计执行毫秒数，样本不足时为空
	EligibleAt     time.Time       `json:"eligible_at"`                     // 最早允许执行的时间
	DueAt          *time.Time      `json:"due_at,omitempty"`                // 期望完成时间，无期限要求时为空
	ExpiresAt      *time.Time      `json:"expires_at,omitempty"`            // 任务失效时间，空表示不设失效时间
}

func encodeSpec(s d.TaskSpec) ([]byte, error) {
	var payload payloadJSON
	switch p := s.Payload.(type) {
	case d.BatchPayload:
		payload.BatchSize = len(p.Members)
	case d.MetadataPayload:
		payload.CollectAvatar = p.CollectAvatar
		payload.ProjectIDs = p.ProjectIDs
		payload.RecoveryRef = p.RecoveryRef
		if p.Range != nil {
			payload.StartID = &p.Range.Low
			payload.EndID = &p.Range.High
		}
	case d.ArchivePayload:
		payload.ProjectID = p.ProjectID
		payload.VersionKey = p.VersionKey
		payload.RecoveryRef = p.RecoveryRef
	case d.CommentsPayload:
		payload.ProjectID = p.ProjectID
		payload.Stream = p.Stream
		payload.Cursor = p.Cursor
		payload.PageSize = p.PageSize
		payload.Stop = p.StopAtCommentID
		payload.RecoveryRef = p.RecoveryRef
	case d.AvatarPayload:
		payload.ProjectID = p.ProjectID
		payload.AvatarUserID = p.UserID
		payload.Username = p.Username
	case d.RepairPayload:
		payload.ProjectID = p.ProjectID
		payload.Asset = p.AssetMD5Ext
		payload.VersionKey = p.VersionKey
		payload.RecoveryRef = p.RecoveryRef
	default:
		return nil, fmt.Errorf("unsupported persisted task type")
	}
	return json.Marshal(specJSON{
		s.Submitter,
		s.WorkKey,
		s.DedupeKey,
		s.TaskType,
		s.Group,
		payload,
		s.ExpectedValue,
		usageOut(s.EstimatedUsage),
		s.EstimatedDurationMS,
		s.EligibleAt,
		s.DueAt,
		s.ExpiresAt,
	})
}
func decodeSpec(raw []byte) (d.TaskSpec, error) {
	var w specJSON
	if err := json.Unmarshal(raw, &w); err != nil {
		return d.TaskSpec{}, err
	}
	p := d.MetadataPayload{
		CollectAvatar: w.Payload.CollectAvatar,
		ProjectIDs:    w.Payload.ProjectIDs,
		RecoveryRef:   w.Payload.RecoveryRef,
	}
	if w.Payload.StartID != nil && w.Payload.EndID != nil {
		p.Range = &d.IDRange{
			Low:  *w.Payload.StartID,
			High: *w.Payload.EndID,
		}
	}
	s := d.TaskSpec{
		Submitter:           w.Submitter,
		WorkKey:             w.WorkKey,
		DedupeKey:           w.DedupeKey,
		TaskType:            w.TaskType,
		Group:               w.Group,
		Payload:             p,
		ExpectedValue:       w.ExpectedValue,
		EstimatedUsage:      w.EstimatedUsage.domain(),
		EstimatedDurationMS: w.Duration,
		EligibleAt:          w.EligibleAt,
		DueAt:               w.DueAt,
		ExpiresAt:           w.ExpiresAt,
	}
	v := w.Payload
	if v.BatchSize > 0 {
		s.Payload = d.BatchPayload{}
		return s, nil
	}
	switch w.TaskType {
	case d.TaskArchive:
		s.Payload = d.ArchivePayload{
			ProjectID:   v.ProjectID,
			VersionKey:  v.VersionKey,
			RecoveryRef: v.RecoveryRef,
		}
	case d.TaskComments:
		s.Payload = d.CommentsPayload{
			ProjectID:       v.ProjectID,
			Stream:          v.Stream,
			Cursor:          v.Cursor,
			PageSize:        v.PageSize,
			StopAtCommentID: v.Stop,
			RecoveryRef:     v.RecoveryRef,
		}
	case "scratch.asset.repair.v1", d.TaskRepair:
		s.TaskType = d.TaskRepair
		if v.AvatarUserID != 0 {
			if w.TaskType != d.TaskRepair || v.Asset != "" || v.VersionKey != "" || v.RecoveryRef != nil {
				return d.TaskSpec{}, d.ErrConflict
			}
			s.Payload = d.AvatarPayload{ProjectID: v.ProjectID, UserID: v.AvatarUserID, Username: v.Username}
			break
		}
		s.Payload = d.RepairPayload{
			ProjectID:   v.ProjectID,
			VersionKey:  v.VersionKey,
			AssetMD5Ext: v.Asset,
			RecoveryRef: v.RecoveryRef,
		}
	}
	return s, s.Validate()
}

type estimateJSON struct {
	Formula d.RuleVersion   `json:"formula"` // 收益计算规则版本
	Unit    d.ValueUnit     `json:"unit"`    // 调度组内的收益计量单位
	Scale   d.ValueScale    `json:"scale"`   // 收益转为整数时的放大倍数
	AsOf    time.Time       `json:"as_of"`   // 估值时点，不使用此后收到的结果
	Inputs  json.RawMessage `json:"inputs"`  // 复算该单收益和用量所需的输入
}

func encodeEstimate(e d.Estimate) ([]byte, error) {
	inputs, err := json.Marshal(e.Inputs)
	if err != nil {
		return nil, err
	}
	return json.Marshal(estimateJSON{
		e.Formula,
		e.Unit,
		e.Scale,
		e.AsOf,
		inputs,
	})
}
func decodeEstimate(raw []byte) (d.Estimate, error) {
	var w estimateJSON
	if err := json.Unmarshal(raw, &w); err != nil {
		return d.Estimate{}, err
	}
	var inputs d.EstimateInputs
	var err error
	if w.Unit != d.UnitCompleteVersion && w.Unit != d.UnitVerifiedAsset && w.Unit != "root_comment" {
		var scan d.ScanEstimateInputs
		err = json.Unmarshal(w.Inputs, &scan)
		inputs = scan
	} else {
		var collection d.CollectionInputs
		err = json.Unmarshal(w.Inputs, &collection)
		inputs = collection
	}
	return d.Estimate{
		Formula: w.Formula,
		Unit:    w.Unit,
		Scale:   w.Scale,
		AsOf:    w.AsOf,
		Inputs:  inputs,
	}, err
}

type factsJSON struct {
	Heat   map[d.ProjectID]d.HeatDecision `json:"heat,omitempty"`   // 逐作品热度计算依据
	Follow *followCounts                  `json:"follow,omitempty"` // 本单可计入后续估值的成果

	Conflict      bool               `json:"conflict,omitempty"`           // 同一事件 ID 是否收到互相矛盾的事实
	Version       d.FactsVersion     `json:"version"`                      // 回执格式版本
	OccurredAt    time.Time          `json:"occurred_at"`                  // 任务进入终态的时间
	ErrorCode     *d.ErrorCode       `json:"error_code,omitempty"`         // 整单失败原因，无错误时省略
	ActualUsage   *usageJSON         `json:"actual_usage,omitempty"`       // 实测累计用量，未上报的维度省略
	Duration      *d.Milliseconds    `json:"actual_duration_ms,omitempty"` // 最终成功尝试的执行毫秒数，缺测时省略
	Metadata      *d.MetadataFacts   `json:"metadata,omitempty"`           // 上游附带的元数据统计，未提供时省略
	Items         []d.MetadataResult `json:"items,omitempty"`              // 首次应用时保存的原始明细，用于核对重复终态
	RecoveryItems []d.MetadataResult `json:"recovery_items,omitempty"`     // 补存所需的观察凭证，超时后仍保留原始依据
}

func factsOut(f d.EventFacts) factsJSON {
	w := factsJSON{
		Version:    f.Version,
		OccurredAt: f.OccurredAt,
		ErrorCode:  f.ErrorCode,
		Duration:   f.ActualDurationMS,
		Metadata:   f.Metadata,
	}
	if f.ActualUsage != nil {
		u := usageOut(*f.ActualUsage)
		w.ActualUsage = &u
	}
	return w
}
func (f factsJSON) domain() d.EventFacts {
	out := d.EventFacts{
		Version:          f.Version,
		OccurredAt:       f.OccurredAt,
		ErrorCode:        f.ErrorCode,
		ActualDurationMS: f.Duration,
		Metadata:         f.Metadata,
	}
	if f.ActualUsage != nil {
		u := f.ActualUsage.domain()
		out.ActualUsage = &u
	}
	return out
}
