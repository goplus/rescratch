package schedulerapi

import (
	"encoding/json"
	"testing"
)

func TestPushRequestValidation(t *testing.T) {
	r := PushRequest{Reports: []PushReport{{ItemID: "item", LeaseID: "lease", State: PushSucceeded, Result: json.RawMessage(`{"ok":true}`)}}}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	r.Reports[0].Result = json.RawMessage(`{"ok":`)
	if err := r.Validate(); err == nil {
		t.Fatal("invalid result accepted")
	}
	if err := (PushRequest{}).Validate(); err == nil {
		t.Fatal("empty reports accepted")
	}
}
