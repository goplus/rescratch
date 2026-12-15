package archive

import (
	"time"

	"github.com/goplus/rescratch/api/archivebase"
)

// Project 对应 projects，只有至少一次元数据成功的项目才创建记录。
type Project struct {
	RepoID           *string
	ProjectID        int64                     // Scratch 项目 ID，主键。
	AuthorUserID     *int64                    // 作者的 Scratch 用户 ID。
	AuthorUsername   *string                   // 最近一次确认的作者名。
	Title            *string                   // 当前标题。
	Description      *string                   // 当前作品介绍。
	Instructions     *string                   // 当前操作说明。
	CreatedAt        *time.Time                // Scratch history.created。
	SharedAt         *time.Time                // Scratch history.shared。
	RemixParentID    *int64                    // 直接改编来源 ID，无本地外键，可未收录。
	RemixRootID      *int64                    // Remix 根作品 ID，无本地外键，可未收录。
	Status           archivebase.ProjectStatus // 最近一次上游检查状态。
	StatusSince      time.Time                 // 当前状态起点，仅状态变化时更新。
	CurrentVersionID *string                   // 当前源码 hash，与 ProjectID 构成版本复合引用。
	FirstSeenAt      time.Time                 // 首次元数据成功的观察时间。
	LastObservedAt   time.Time                 // 最近观察时间。
	CreatedAtDB      time.Time                 // 本地记录创建时间。
	UpdatedAtDB      time.Time                 // 本地记录更新时间。
}
