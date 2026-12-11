package collect

import "time"

// PendingSourceRetry 保留已校验的源码。重新确认公开性和上游 modified 后，补件可复用该对象。
type PendingSourceRetry struct {
	ProjectID    int64
	RepoID       string
	SourceSHA256 string
	ObservedAt   time.Time
	Modified     *time.Time
}
