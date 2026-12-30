package schedulerapi

import (
	"encoding/json"
	"testing"
)

func TestPushReportValidationBranches(t *testing.T) {
	valid := PushReport{ItemID: "i", LeaseID: "l", State: PushSucceeded}
	for _, report := range []PushReport{{}, {ItemID: "i", LeaseID: "l", State: "bad"}, {ItemID: "i", LeaseID: "l", State: PushSucceeded, Result: json.RawMessage(`{"x":`)}, {ItemID: "i", LeaseID: "l", State: PushSucceeded, ActualUsage: ResourceVector{"unknown": 1}}} {
		if err := report.Validate(); err == nil {
			t.Fatalf("invalid report accepted: %+v", report)
		}
	}
	negative := int64(-1)
	valid.DurationMS = &negative
	if err := valid.Validate(); err == nil {
		t.Fatal("negative duration accepted")
	}
}

func TestPushRequestValidationBoundaries(t *testing.T) {
	if err := (PushRequest{Reports: []PushReport{{ItemID: "i", LeaseID: "l", State: PushSucceeded}}}).Validate(); err != nil {
		t.Fatal(err)
	}
	tooMany := make([]PushReport, 257)
	if err := (PushRequest{Reports: tooMany}).Validate(); err == nil {
		t.Fatal("too many reports accepted")
	}
}
