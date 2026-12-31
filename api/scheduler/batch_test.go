package schedulerapi

import "testing"

func TestBatchHandoffValidation(t *testing.T) {
	if err := (BatchSubmitRequest{Group: "g", TaskType: "t", Items: []BatchSubmitTask{{WorkKey: "w"}}}).Validate(); err != nil {
		t.Fatal(err)
	}
	for _, request := range []BatchSubmitRequest{
		{},
		{Group: "g", TaskType: "t"},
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
}
