package handler

import (
	"errors"
	"fmt"
	"math"
	"strings"

	executorapi "github.com/goplus/rescratch/api/executor"
	"github.com/goplus/rescratch/internal/source/scratch"
)

// 发现侧直接序列化任务参数。这里沿用它的字段、类型和空值含义，
// 只在采集边界增加校验，不依赖发现侧的数据库编码。

// ProjectMetadataPayload 使用闭区间或升序去重的作品编号列表，二者只能选一个。
type ProjectMetadataPayload executorapi.MetadataPayload

// Validate 在展开区间前限制批量大小，避免超出发现侧可结算的作品数。
func (p ProjectMetadataPayload) Validate() error {
	if (p.Range == nil) == (len(p.ProjectIDs) == 0) {
		return errors.New("exactly one of Range and ProjectIDs is required")
	}
	if p.Range != nil {
		if err := p.Range.Validate(); err != nil {
			return fmt.Errorf("Range: %w", err)
		}
		if p.Range.High-p.Range.Low >= executorapi.MaxBatchSize {
			return errors.New("Range exceeds batch limit")
		}
	}
	if len(p.ProjectIDs) > executorapi.MaxBatchSize {
		return errors.New("ProjectIDs exceeds batch limit")
	}
	for i, id := range p.ProjectIDs {
		if id <= 0 || id == math.MaxInt64 || (i > 0 && p.ProjectIDs[i-1] >= id) {
			return fmt.Errorf("ProjectIDs[%d] must be positive, below MaxInt64 and strictly increasing", i)
		}
	}
	return validateRecovery(p.RecoveryRef)
}

// ProjectArchivePayload 通过版本指纹或带 obs: 前缀的观察引用指定归档目标。
type ProjectArchivePayload executorapi.ArchivePayload

// Validate 防止排队期间作品发生变化后，归档操作误取最新版本。
func (p ProjectArchivePayload) Validate() error {
	if p.ProjectID <= 0 {
		return errors.New("ProjectID must be positive")
	}
	observation, ok := strings.CutPrefix(string(p.VersionKey), "obs:")
	if !executorapi.VersionID(p.VersionKey).Valid() && (!ok || strings.TrimSpace(observation) == "") {
		return errors.New("VersionKey requires a version fingerprint or obs: reference")
	}
	return validateRecovery(p.RecoveryRef)
}

// CommentsPagePayload 只读取一页主评论。首页游标为空，续页原样传回上次的游标。
type CommentsPagePayload executorapi.CommentsPayload

// Validate 检查分页大小和增量停止边界，游标由采集操作解释。
func (p CommentsPagePayload) Validate() error {
	switch {
	case p.ProjectID <= 0:
		return errors.New("ProjectID must be positive")
	case p.Stream != executorapi.RootComments:
		return errors.New("Stream must be roots")
	case p.PageSize != 40:
		return errors.New("PageSize must be 40")
	case p.Cursor != nil && strings.TrimSpace(string(*p.Cursor)) == "":
		return errors.New("Cursor must be nonblank when set")
	case p.StopAtCommentID != nil && *p.StopAtCommentID <= 0:
		return errors.New("StopAtCommentID must be positive when set")
	}
	return validateRecovery(p.RecoveryRef)
}

type AssetCollectPayload executorapi.AssetCollectPayload

func (p AssetCollectPayload) Validate() error {
	switch p.Kind {
	case executorapi.AssetProject:
		if p.Project != nil && p.Avatar == nil {
			return AssetRepairPayload(*p.Project).Validate()
		}
	case executorapi.AssetAvatar:
		if a := p.Avatar; a != nil && p.Project == nil && a.ProjectID > 0 && a.UserID > 0 && strings.TrimSpace(a.Username) != "" {
			return nil
		}
	}
	return errors.New("invalid asset kind or payload")
}

// AssetRepairPayload 用作品编号、源码版本指纹和素材文件名定位一条缺失引用。
type AssetRepairPayload executorapi.RepairPayload

// Validate 复用源码解析时的文件名规则，禁止将路径当作素材键。
func (p AssetRepairPayload) Validate() error {
	if p.ProjectID <= 0 {
		return errors.New("ProjectID must be positive")
	}
	if !executorapi.VersionID(p.VersionKey).Valid() {
		return errors.New("VersionKey must be a version fingerprint")
	}
	if !scratch.ValidMD5Ext(string(p.AssetMD5Ext)) {
		return errors.New("AssetMD5Ext requires a lowercase MD5 and extension")
	}
	return validateRecovery(p.RecoveryRef)
}

// 未提供引用表示重新采集。仅补存时必须明确给出可复用的结果引用。
func validateRecovery(ref *executorapi.RecoveryRef) error {
	if ref != nil && strings.TrimSpace(string(*ref)) == "" {
		return errors.New("RecoveryRef must be nonblank when set")
	}
	return nil
}
