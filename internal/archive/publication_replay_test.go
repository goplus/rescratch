package archive

import (
	"errors"
	"testing"
)

func TestReplay(t *testing.T) {
	pub := Publication{ProjectID: 1, Digest: "digest"}
	lookupErr := errors.New("unavailable")
	for _, tc := range []struct {
		name               string
		found              bool
		project            int64
		digest             string
		lookupErr, wantErr error
		receipt            string
		replayed           bool
	}{
		{"first", false, 0, "", nil, nil, "", false},
		{"replay", true, 1, "digest", nil, nil, "saved", true},
		{"different body", true, 1, "other", nil, ErrPublicationMismatch, "", false},
		{"different project", true, 2, "digest", nil, ErrPublicationMismatch, "", false},
		{"lookup error", false, 0, "", lookupErr, lookupErr, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, replayed, err := Replay(pub, PublicationRecord{ProjectID: tc.project, Digest: tc.digest, Receipt: Receipt("saved")}, tc.found, tc.lookupErr)
			if string(r) != tc.receipt || replayed != tc.replayed || !errors.Is(err, tc.wantErr) {
				t.Fatalf("receipt %q replayed %v error %v", r, replayed, err)
			}
		})
	}
}
