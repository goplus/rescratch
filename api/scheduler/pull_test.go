package schedulerapi

import "testing"

func TestPullRequestValidationBoundaries(t *testing.T) {
	for _, request := range []PullRequest{{MaxItems: 0}, {MaxItems: 257}, {MaxItems: 1, WaitMS: -1}, {MaxItems: 1, WaitMS: 5001}} {
		if err := request.Validate(); err == nil {
			t.Fatalf("invalid pull request accepted: %+v", request)
		}
	}
	if err := (PullRequest{MaxItems: 1, WaitMS: 5000}).Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestPullIdentityValidation(t *testing.T) {
	for _, identity := range []PullIdentity{{}, {ExecutorID: "e"}, {SessionID: "s"}, {ExecutorID: " ", SessionID: "s"}} {
		if err := identity.Validate(); err == nil {
			t.Fatalf("invalid identity accepted: %+v", identity)
		}
	}
	if err := (PullIdentity{ExecutorID: "e", SessionID: "s"}).Validate(); err != nil {
		t.Fatal(err)
	}
}
