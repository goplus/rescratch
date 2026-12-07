package archive

type ProjectFormat string
type VersionAssetStatus string
type ObservationResult string
type HashAlgorithm string
type MissingAsset struct {
	MD5Ext string `json:"md5ext"`
	Reason string `json:"reason"`
}
