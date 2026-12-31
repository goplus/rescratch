package schedulerapi

import "testing"

func TestBatchHandoffValidation(t *testing.T) {
	if err := (BatchSubmitRequest{Group: "g", TaskType: "t", Items: []BatchSubmitTask{{WorkKey: "w"}}}).Validate(); err != nil {
		t.Fatal(err)
	}
	for _, request := range []BatchSubmitRequest{
		{},
		{Group: "g", TaskType: "t"},
		{Group: "g", TaskType: "t", Admission: "unknown", Items: []BatchSubmitTask{{WorkKey: "x"}}},
		{Group: "g", TaskType: "t", Items: []BatchSubmitTask{{WorkKey: "x"}, {WorkKey: "x"}}},
	} {
		if err := request.Validate(); err == nil {
			t.Fatal("accepted invalid batch request")
		}
	}
	if err := (ResultsPullRequest{Limit: 1001}).Validate(); err == nil {
		t.Fatal("accepted oversized results page")
	}
	if err := (ResultsAckRequest{TaskIDs: []string{"same", "same"}}).Validate(); err == nil {
		t.Fatal("accepted duplicate ACK IDs")
	}
	if err := (ResultsPullRequest{Limit: -1}).Validate(); err == nil {
		t.Fatal("accepted negative results page")
	}
	if err := (ResultsAckRequest{}).Validate(); err == nil {
		t.Fatal("accepted empty ACK")
	}
	items := make([]BatchSubmitTask, 2001)
	if err := (BatchSubmitRequest{Group: "g", TaskType: "t", Items: items}).Validate(); err == nil {
		t.Fatal("accepted oversized batch")
	}
}
