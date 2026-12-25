package plan

import "time"

type Action int

const (
	Collect Action = iota
	Skip
)

type Reason string

const (
	ReasonUnchanged        Reason = "UNCHANGED"
	ReasonModified         Reason = "MODIFIED"
	ReasonPendingRetry     Reason = "PENDING_RETRY"
	ReasonAssetGap         Reason = "ASSET_GAP"
	ReasonThumbnailMissing Reason = "THUMBNAIL_MISSING"
)

type State struct {
	VerifiedModified, ThumbnailModified *time.Time
	Pending, HasSource, HasThumbnail    bool
	Files, Assets                       int
}

func Decide(state State, modified *time.Time) (Action, Reason) {
	switch {
	case state.Pending:
		return Collect, ReasonPendingRetry
	case modified == nil || state.VerifiedModified == nil || !modified.Equal(*state.VerifiedModified) || !state.HasSource:
		return Collect, ReasonModified
	case state.Files != state.Assets+1:
		return Collect, ReasonAssetGap
	case !state.HasThumbnail || state.ThumbnailModified == nil || !modified.Equal(*state.ThumbnailModified):
		return Collect, ReasonThumbnailMissing
	default:
		return Skip, ReasonUnchanged
	}
}
