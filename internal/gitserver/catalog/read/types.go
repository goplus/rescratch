// Package read provides the Catalog projections consumed by the public Web API.
package read

import (
	"errors"
	"time"

	api "github.com/goplus/rescratch/api/web"
)

// ErrProjectNotFound 由查询适配层表示项目不存在；其他错误映射为 503。
var ErrProjectNotFound = errors.New("project not found")

// ProjectFilter 是已验证且去掉传输游标的查询条件。
type ProjectFilter struct {
	Query         string
	Status        string
	Source        string
	Sort          string
	AfterObserved *time.Time
	AfterID       int64
	Limit         int // 包含用于判断下一页的一行，最大 201。
}

var (
	ErrVersionNotFound            = errors.New("version not found")
	ErrHistoryNotFound            = errors.New("history event not found")
	ErrHistorySnapshotUnavailable = errors.New("historical asset availability was not recorded")
	ErrThumbnailNotFound          = errors.New("thumbnail not found")
	ErrAssetNotFound              = errors.New("asset not found")
	ErrAmbiguousVersion           = errors.New("ambiguous version prefix")
	ErrStorageUnavailable         = errors.New("archive reader unavailable")
	ErrArchivedObjectLost         = errors.New("archived object lost")
)

// HistoryFilter 的 BeforeAt/BeforeObservationID 是倒序分页完整排序键，Limit 包含探测下一页的一行。
type HistoryFilter struct {
	Date                string
	BeforeAt            time.Time
	BeforeObservationID int64
	Limit               int
}

// HistoryItem 保存内部排序位置，HTTP 响应仅输出嵌入的事件 DTO。
type HistoryItem struct {
	api.VersionHistoryItemResponse
	ObservationID int64 `json:"observationId"`
}

// Revision 是已经过语法校验的源码引用；Offset、Prefix、At 至多一个生效。
type Revision struct {
	Offset int64
	Prefix string
	At     *time.Time
}

// FileReference 是一次业务读视图固定的对象引用，不包含 Kodo key 或临时 URL。
type FileReference struct {
	RepoID, CommitID, Path, HashAlgorithm, ContentHash string `json:"-"`
	BlobID                                             int64  `json:"blobId"`
	ByteSize                                           int64  `json:"byteSize"`
	VerificationStatus                                 string `json:"verificationStatus"`
}

// SourceReference 只包含 raw 定位所需信息，不加载素材清单或观察历史。
type SourceReference struct {
	VersionID string         `json:"versionId"`
	Format    string         `json:"format"`
	ByteSize  int64          `json:"byteSize"`
	File      *FileReference `json:"file"`
}
