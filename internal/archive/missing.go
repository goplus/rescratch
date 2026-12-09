package archive

import (
	"github.com/goplus/rescratch/api/archivebase"
)

type MissingAsset struct {
	MD5Ext string                         `json:"md5ext"` // 上游素材文件名。
	Reason archivebase.VersionAssetStatus `json:"reason"` // 缺失、MD5 不匹配或本地对象丢失。
}
