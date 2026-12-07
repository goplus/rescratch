package archive

import "time"

// BlobDigest 是从对象原始字节校验的辅助摘要；相同 MD5 可对应不同物理对象。
type BlobDigest struct {
	BlobID     int64
	Algorithm  HashAlgorithm
	Digest     string
	VerifiedAt time.Time
}

// BlobKind 表示 Kodo 对象的用途。
type BlobKind string

const (
	BlobKindProject     BlobKind = "project"      // 原始项目文件。
	BlobKindAsset       BlobKind = "asset"        // 图片、声音等素材。
	BlobKindThumbnail   BlobKind = "thumbnail"    // 项目缩略图。
	BlobKindRawMetadata BlobKind = "raw_metadata" // 去除 token 后的元数据原文。
	BlobKindRepository  BlobKind = "repository"
)

// StorageEncoding 表示 Kodo 内部对象编码，下载时须恢复原始字节。
type StorageEncoding string

const (
	StorageEncodingIdentity StorageEncoding = "identity" // 默认不压缩。
	StorageEncodingZstd     StorageEncoding = "zstd"     // 预留压缩编码。
)

// BlobVerificationStatus 描述 Kodo 对象的校验状态，与 AssetStatus 独立。
// M1 在上传并校验后登记 blob，正常首次入库使用 verified；Go 零值不等于默认值。
type BlobVerificationStatus string

const (
	BlobVerificationPending  BlobVerificationStatus = "pending"  // 对象待重新校验，不作为正常首次登记状态。
	BlobVerificationVerified BlobVerificationStatus = "verified" // 已校验。
	BlobVerificationMissing  BlobVerificationStatus = "missing"  // Kodo 对象不存在。
	BlobVerificationBadHash  BlobVerificationStatus = "bad_hash" // 对象内容校验不匹配。
)

// Blob 对应 blobs，仅保存对象索引，不保存文件正文或 Kodo 凭据。
// (BlobKind, HashAlgorithm, ContentHash) 为内容去重键，ObjectKey 唯一。
type Blob struct {
	BlobID             int64                  // 内部对象 ID，主键。
	BlobKind           BlobKind               // 对象用途。
	HashAlgorithm      HashAlgorithm          // hash 算法。
	ContentHash        string                 // 原始字节的小写十六进制 hash。
	ObjectKey          string                 // Kodo key；素材使用 asset/<前两位>/<MD5>，不含扩展名。
	ByteSize           int64                  // 原始字节数。
	ContentType        *string                // MIME 类型，可未知。
	StorageEncoding    StorageEncoding        // 对象内部编码。
	StoredByteSize     *int64                 // Kodo 实际存储字节数，可未知。
	VerificationStatus BlobVerificationStatus // 当前对象校验状态。
	FirstSeenAt        time.Time              // 首次写入或引用时间。
	LastSeenAt         time.Time              // 最近引用时间。
	LastVerifiedAt     *time.Time             // 最近确认对象存在的时间。
	CreatedAt          time.Time              // 索引创建时间。
}

// AssetStatus 表示全局素材下载/验证状态，与版本引用状态独立。
type AssetStatus string

const (
	AssetStatusReferenced AssetStatus = "referenced" // 已发现引用，尚未校验成功。
	AssetStatusVerified   AssetStatus = "verified"   // 下载并校验成功。
	AssetStatusMissing    AssetStatus = "missing"    // 已确认上游缺失。
	AssetStatusBadHash    AssetStatus = "bad_hash"   // 下载内容 MD5 不匹配。
	AssetStatusLost       AssetStatus = "lost"       // 先前保存的本地对象丢失。
)

// Asset 对应 assets。MD5Ext 为主键，须完整匹配 ^[a-f0-9]{32}[.][a-z0-9]{1,16}$。
// 同 MD5 不同扩展名可以共享 BlobID，MD5Ext 仍用于上游地址和导出文件名。
type Asset struct {
	MD5Ext        string      // 上游素材文件名。
	AssetID       string      // 文件名中的 32 位 MD5。
	DataFormat    string      // 扩展名，例如 svg、png、wav。
	BlobID        *int64      // 校验成功后关联的 blob。
	ContentSHA256 *string     // 实际内容 SHA-256，用于审计。
	Status        AssetStatus // 当前全局素材状态。
	RetryCount    int32       // 素材补偿重试次数。
	FirstSeenAt   time.Time   // 首次引用时间。
	LastSeenAt    time.Time   // 最近引用时间。
	LastCheckedAt *time.Time  // 最近下载或校验时间。
	LastErrorCode *string     // 最近失败原因。
}
