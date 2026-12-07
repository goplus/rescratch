package archive

import "time"

// ProjectStatus 表示项目最近一次检查的状态，gone 不等于永久删除。
type ProjectStatus string

const (
	ProjectStatusActive ProjectStatus = "active" // 最近一次成功访问。
	ProjectStatusGone   ProjectStatus = "gone"   // 最近一次上游元数据返回 404 或已确认作品非公开。
	ProjectStatusError  ProjectStatus = "error"  // 最近一次检查失败。
)

// Project 对应 projects，只有至少一次元数据成功的项目才创建记录。
type Project struct {
	RepoID           *string
	ProjectID        int64         // Scratch 项目 ID，主键。
	AuthorUserID     *int64        // 作者的 Scratch 用户 ID。
	AuthorUsername   *string       // 最近一次确认的作者名。
	Title            *string       // 当前标题。
	Description      *string       // 当前作品介绍。
	Instructions     *string       // 当前操作说明。
	CreatedAt        *time.Time    // Scratch history.created。
	SharedAt         *time.Time    // Scratch history.shared。
	RemixParentID    *int64        // 直接改编来源 ID，无本地外键，可未收录。
	RemixRootID      *int64        // Remix 根作品 ID，无本地外键，可未收录。
	Status           ProjectStatus // 最近一次上游检查状态。
	StatusSince      time.Time     // 当前状态起点，仅状态变化时更新。
	CurrentVersionID *string       // 当前源码 hash，与 ProjectID 构成版本复合引用。
	FirstSeenAt      time.Time     // 首次元数据成功的观察时间。
	LastObservedAt   time.Time     // 最近观察时间。
	CreatedAtDB      time.Time     // 本地记录创建时间。
	UpdatedAtDB      time.Time     // 本地记录更新时间。
}

// CrawlState 对应 crawl_state，ProjectID 是主键及 projects 外键。
// 源码及版本校验入库成功即可推进水位；partial 素材走补偿，不重下已存源码。
type CrawlState struct {
	ProjectID          int64      // 关联项目 ID。
	LastCheckedAt      *time.Time // 最近元数据检查时间。
	VerifiedModifiedAt *time.Time // 已成功保存源码对应的上游 modified。
	LastFileVerifiedAt *time.Time // 最近成功验证源码的时间。
	FailCount          int32      // 跨轮次连续失败次数。
	UpdatedAt          time.Time  // 水位记录更新时间。
}
