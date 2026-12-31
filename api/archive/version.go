package archive

import "time"

type Version struct {
	OnDemand  bool             `json:"onDemand,omitempty"`
	VersionID string           `json:"versionId"`
	CommitID  string           `json:"commitId"`
	Modified  *time.Time       `json:"upstreamModifiedAt"`
	Source    Source           `json:"source"`
	Complete  bool             `json:"complete"`
	Files     []RepositoryFile `json:"files"`
	Assets    []Asset          `json:"assets"`
}
