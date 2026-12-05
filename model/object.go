package model

import "time"

// BlobDigest 是从对象原始字节校验的辅助摘要；相同 MD5 可对应不同物理对象。
type BlobDigest struct {
	BlobID     int64         `db:"blob_id"`
	Algorithm  HashAlgorithm `db:"algorithm"`
	Digest     string        `db:"digest"`
	VerifiedAt time.Time     `db:"verified_at"`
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

// HashAlgorithm 表示对象的内容 hash 算法。
type HashAlgorithm string

const (
	HashAlgorithmMD5    HashAlgorithm = "md5"    // 素材内容身份。
	HashAlgorithmSHA256 HashAlgorithm = "sha256" // 项目文件、缩略图和元数据内容身份。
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
	BlobID             int64                  `db:"blob_id"`             // 内部对象 ID，主键。
	BlobKind           BlobKind               `db:"blob_kind"`           // 对象用途。
	HashAlgorithm      HashAlgorithm          `db:"hash_algorithm"`      // hash 算法。
	ContentHash        string                 `db:"content_hash"`        // 原始字节的小写十六进制 hash。
	ObjectKey          string                 `db:"object_key"`          // Kodo key；素材使用 asset/<前两位>/<MD5>，不含扩展名。
	ByteSize           int64                  `db:"byte_size"`           // 原始字节数。
	ContentType        *string                `db:"content_type"`        // MIME 类型，可未知。
	StorageEncoding    StorageEncoding        `db:"storage_encoding"`    // 对象内部编码。
	StoredByteSize     *int64                 `db:"stored_byte_size"`    // Kodo 实际存储字节数，可未知。
	VerificationStatus BlobVerificationStatus `db:"verification_status"` // 当前对象校验状态。
	FirstSeenAt        time.Time              `db:"first_seen_at"`       // 首次写入或引用时间。
	LastSeenAt         time.Time              `db:"last_seen_at"`        // 最近引用时间。
	LastVerifiedAt     *time.Time             `db:"last_verified_at"`    // 最近确认对象存在的时间。
	CreatedAt          time.Time              `db:"created_at"`          // 索引创建时间。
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
	MD5Ext        string      `db:"md5ext"`          // 上游素材文件名。
	AssetID       string      `db:"asset_id"`        // 文件名中的 32 位 MD5。
	DataFormat    string      `db:"data_format"`     // 扩展名，例如 svg、png、wav。
	BlobID        *int64      `db:"blob_id"`         // 校验成功后关联的 blob。
	ContentSHA256 *string     `db:"content_sha256"`  // 实际内容 SHA-256，用于审计。
	Status        AssetStatus `db:"status"`          // 当前全局素材状态。
	RetryCount    int32       `db:"retry_count"`     // 素材补偿重试次数。
	FirstSeenAt   time.Time   `db:"first_seen_at"`   // 首次引用时间。
	LastSeenAt    time.Time   `db:"last_seen_at"`    // 最近引用时间。
	LastCheckedAt *time.Time  `db:"last_checked_at"` // 最近下载或校验时间。
	LastErrorCode *string     `db:"last_error_code"` // 最近失败原因。
}
