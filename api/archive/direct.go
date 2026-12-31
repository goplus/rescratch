package archive

// UploadIntent identifies immutable content across retries.
type UploadIntent struct {
	SHA256 string `json:"sha256"`
	MD5    string `json:"md5,omitempty"`
	Size   int64  `json:"size"`
}
type UploadGrant struct {
	State    string `json:"state"`
	ID       string `json:"id,omitempty"`
	Endpoint string `json:"endpoint,omitempty"`
	Key      string `json:"key,omitempty"`
	Token    string `json:"token,omitempty"`
}
