package archive

type Object struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}
