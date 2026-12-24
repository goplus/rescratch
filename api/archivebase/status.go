package archivebase

// BlobVerificationStatus 描述 Kodo 对象的校验状态，与 AssetStatus 独立。
// M1 在上传并校验后登记 blob，正常首次入库使用 verified；Go 零值不等于默认值。
type BlobVerificationStatus string

const (
	BlobVerificationPending  BlobVerificationStatus = "pending"  // 对象待重新校验，不作为正常首次登记状态。
	BlobVerificationVerified BlobVerificationStatus = "verified" // 已校验。
	BlobVerificationMissing  BlobVerificationStatus = "missing"  // Kodo 对象不存在。
	BlobVerificationBadHash  BlobVerificationStatus = "bad_hash" // 对象内容校验不匹配。
)

// AssetStatus 表示全局素材下载/验证状态，与版本引用状态独立。
type AssetStatus string

const (
	AssetStatusReferenced AssetStatus = "referenced" // 已发现引用，尚未校验成功。
	AssetStatusVerified   AssetStatus = "verified"   // 下载并校验成功。
	AssetStatusMissing    AssetStatus = "missing"    // 已确认上游缺失。
	AssetStatusBadHash    AssetStatus = "bad_hash"   // 下载内容 MD5 不匹配。
	AssetStatusLost       AssetStatus = "lost"       // 先前保存的本地对象丢失。
)

// ProjectStatus 表示项目最近一次检查的状态，gone 不等于永久删除。
type ProjectStatus string

const (
	ProjectStatusActive ProjectStatus = "active" // 最近一次成功访问。
	ProjectStatusGone   ProjectStatus = "gone"   // 最近一次上游元数据返回 404 或已确认作品非公开。
	ProjectStatusError  ProjectStatus = "error"  // 最近一次检查失败。
)

// VersionAssetStatus 表示某版本对素材的引用状态。
type VersionAssetStatus string

const (
	VersionAssetStatusOK      VersionAssetStatus = "ok"       // 引用素材可用。
	VersionAssetStatusMissing VersionAssetStatus = "missing"  // 上游素材已确认缺失。
	VersionAssetStatusBadHash VersionAssetStatus = "bad_hash" // 素材校验失败。
	VersionAssetStatusLost    VersionAssetStatus = "lost"     // 原本已存的对象丢失。
)

// ObservationResult 表示单次观察的事实结果。
type ObservationResult string

const (
	ObservationResultMetadata ObservationResult = "metadata" // 仅保存公开元数据和指标，不声明源码版本。
	ObservationResultOK       ObservationResult = "ok"       // 确认到有效源码版本，素材可以部分缺失。
	ObservationResultGone     ObservationResult = "gone"     // 已收录项目本轮上游元数据返回 404 或已确认作品非公开。
	ObservationResultError    ObservationResult = "error"    // 本次观察失败。
)

// ObservationCollectionStatus 表示本次观察记录的采集终态。
type ObservationCollectionStatus string

const (
	ObservationCollectionMetadata     ObservationCollectionStatus = "metadata"
	ObservationCollectionComplete     ObservationCollectionStatus = "complete"
	ObservationCollectionPartial      ObservationCollectionStatus = "partial"
	ObservationCollectionInaccessible ObservationCollectionStatus = "inaccessible"
	ObservationCollectionFailed       ObservationCollectionStatus = "failed"
)
