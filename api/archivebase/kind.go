package archivebase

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
	BlobKindAvatar      BlobKind = "avatar"
	BlobKindRepository  BlobKind = "repository"
)

// StorageEncoding 表示 Kodo 内部对象编码，下载时须恢复原始字节。
type StorageEncoding string

const (
	StorageEncodingIdentity StorageEncoding = "identity" // 默认不压缩。
	StorageEncodingZstd     StorageEncoding = "zstd"     // 预留压缩编码。
)

type CommitMode string

const (
	CommitModeMain     CommitMode = "main"
	CommitModeDetached CommitMode = "detached"
)

// SnapshotKind identifies whether a publication supplies files or reuses an existing commit.
type SnapshotKind string

const (
	SnapshotKindReplace SnapshotKind = "replace"
	SnapshotKindReuse   SnapshotKind = "reuse"
)
