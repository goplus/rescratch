package archive

import (
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
)

// BlobDigest 是从对象原始字节校验的辅助摘要；相同 MD5 可对应不同物理对象。
type BlobDigest struct {
	BlobID     int64
	Algorithm  archiveapi.HashAlgorithm
	Digest     string
	VerifiedAt time.Time
}

// Blob 对应 blobs，仅保存对象索引，不保存文件正文或 Kodo 凭据。
// (BlobKind, HashAlgorithm, ContentHash) 为内容去重键，ObjectKey 唯一。
type Blob struct {
	BlobID             int64                             // 内部对象 ID，主键。
	BlobKind           archiveapi.BlobKind               // 对象用途。
	HashAlgorithm      archiveapi.HashAlgorithm          // hash 算法。
	ContentHash        string                            // 原始字节的小写十六进制 hash。
	ObjectKey          string                            // Kodo key；素材使用 asset/<前两位>/<MD5>，不含扩展名。
	ByteSize           int64                             // 原始字节数。
	ContentType        *string                           // MIME 类型，可未知。
	StorageEncoding    archiveapi.StorageEncoding        // 对象内部编码。
	StoredByteSize     *int64                            // Kodo 实际存储字节数，可未知。
	VerificationStatus archiveapi.BlobVerificationStatus // 当前对象校验状态。
	FirstSeenAt        time.Time                         // 首次写入或引用时间。
	LastSeenAt         time.Time                         // 最近引用时间。
	LastVerifiedAt     *time.Time                        // 最近确认对象存在的时间。
	CreatedAt          time.Time                         // 索引创建时间。
}

// Asset 对应 assets。MD5Ext 为主键，须完整匹配 ^[a-f0-9]{32}[.][a-z0-9]{1,16}$。
// 同 MD5 不同扩展名可以共享 BlobID，MD5Ext 仍用于上游地址和导出文件名。
type Asset struct {
	MD5Ext        string                 // 上游素材文件名。
	AssetID       string                 // 文件名中的 32 位 MD5。
	DataFormat    string                 // 扩展名，例如 svg、png、wav。
	BlobID        *int64                 // 校验成功后关联的 blob。
	ContentSHA256 *string                // 实际内容 SHA-256，用于审计。
	Status        archiveapi.AssetStatus // 当前全局素材状态。
	RetryCount    int32                  // 素材补偿重试次数。
	FirstSeenAt   time.Time              // 首次引用时间。
	LastSeenAt    time.Time              // 最近引用时间。
	LastCheckedAt *time.Time             // 最近下载或校验时间。
	LastErrorCode *string                // 最近失败原因。
}
