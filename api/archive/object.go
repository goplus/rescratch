package archive

// HashAlgorithm 表示对象的内容 hash 算法。
type HashAlgorithm string

const (
	HashAlgorithmMD5    HashAlgorithm = "md5"    // 素材内容身份。
	HashAlgorithmSHA256 HashAlgorithm = "sha256" // 项目文件、缩略图和元数据内容身份。
)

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

// AssetStatus 表示全局素材下载/验证状态，与版本引用状态独立。
type AssetStatus string

const (
	AssetStatusReferenced AssetStatus = "referenced" // 已发现引用，尚未校验成功。
	AssetStatusVerified   AssetStatus = "verified"   // 下载并校验成功。
	AssetStatusMissing    AssetStatus = "missing"    // 已确认上游缺失。
	AssetStatusBadHash    AssetStatus = "bad_hash"   // 下载内容 MD5 不匹配。
	AssetStatusLost       AssetStatus = "lost"       // 先前保存的本地对象丢失。
)
