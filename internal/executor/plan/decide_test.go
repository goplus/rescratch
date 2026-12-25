package plan

import (
	"testing"
	"time"
)

func TestDecide(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		reason Reason
		action Action
		change func(*State)
	}{
		{ReasonUnchanged, Skip, func(*State) {}},
		{ReasonPendingRetry, Collect, func(s *State) { s.Pending = true }},
		{ReasonModified, Collect, func(s *State) { s.VerifiedModified = nil }},
		{ReasonModified, Collect, func(s *State) { s.HasSource = false }},
		{ReasonThumbnailMissing, Collect, func(s *State) { s.ThumbnailModified = nil }},
		{ReasonAssetGap, Collect, func(s *State) { s.Assets++ }},
		{ReasonThumbnailMissing, Collect, func(s *State) { s.HasThumbnail = false }},
	} {
		t.Run(string(tc.reason), func(t *testing.T) {
			s := State{VerifiedModified: &now, ThumbnailModified: &now, HasSource: true, HasThumbnail: true, Files: 1}
			tc.change(&s)
			for range 2 {
				if a, r := Decide(s, &now); a != tc.action || r != tc.reason {
					t.Fatalf("got (%v, %s), want (%v, %s)", a, r, tc.action, tc.reason)
				}
			}
		})
	}
}
