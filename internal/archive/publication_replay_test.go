package archive

import (
	"context"
	"errors"
	"testing"
)

type replayStore struct {
	record PublicationRecord
	found  bool
	err    error
	calls  int
}

func (s *replayStore) Lookup(context.Context, PublicationKey) (PublicationRecord, bool, error) {
	return s.record, s.found, s.err
}

func (s *replayStore) Execute(context.Context, Publication) (Receipt, bool, error) {
	s.calls++
	return Receipt("new"), true, nil
}

func TestPublish(t *testing.T) {
	pub := Publication{ProjectID: 1, Digest: "digest"}
	lookupErr := errors.New("unavailable")
	for _, tc := range []struct {
		name               string
		found              bool
		project            int64
		digest             string
		lookupErr, wantErr error
		receipt            string
		created            bool
	}{
		{"first", false, 0, "", nil, nil, "new", true},
		{"replay", true, 1, "digest", nil, nil, "saved", false},
		{"different body", true, 1, "other", nil, ErrPublicationMismatch, "", false},
		{"different project", true, 2, "digest", nil, ErrPublicationMismatch, "", false},
		{"lookup error", false, 0, "", lookupErr, lookupErr, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &replayStore{record: PublicationRecord{ProjectID: tc.project, Digest: tc.digest, Receipt: Receipt("saved")}, found: tc.found, err: tc.lookupErr}
			r, created, err := Publish(t.Context(), s, pub)
			if string(r) != tc.receipt || created != tc.created || !errors.Is(err, tc.wantErr) || (s.calls == 1) != created {
				t.Fatalf("receipt %q created %v executions %d error %v", r, created, s.calls, err)
			}
		})
	}
}
