package archive

// ProjectStatus 表示项目最近一次检查的状态，gone 不等于永久删除。
type ProjectStatus string

const (
	ProjectStatusActive ProjectStatus = "active" // 最近一次成功访问。
	ProjectStatusGone   ProjectStatus = "gone"   // 最近一次上游元数据返回 404 或已确认作品非公开。
	ProjectStatusError  ProjectStatus = "error"  // 最近一次检查失败。
)
