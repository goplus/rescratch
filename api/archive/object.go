package archive

// HashAlgorithm 表示对象的内容 hash 算法。
type HashAlgorithm string

const (
	HashAlgorithmMD5    HashAlgorithm = "md5"    // 素材内容身份。
	HashAlgorithmSHA256 HashAlgorithm = "sha256" // 项目文件、缩略图和元数据内容身份。
)
