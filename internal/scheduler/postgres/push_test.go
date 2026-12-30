package postgres

import (
	"errors"
	"testing"

	api "github.com/goplus/rescratch/api/scheduler"
)

func TestPushRejectsInvalidRequestBeforeDatabase(t *testing.T) {
	c, _ := fixture(t)
	identity := api.PullIdentity{ExecutorID: "node", SessionID: "session"}
	if _, err := c.Push(t.Context(), identity, "key", api.PushRequest{}); err == nil {
		t.Fatal("empty push accepted")
	}
	if _, err := c.Push(t.Context(), api.PullIdentity{}, "key", api.PushRequest{Reports: []api.PushReport{{ItemID: "i", LeaseID: "l", State: api.PushSucceeded}}}); err == nil {
		t.Fatal("invalid identity accepted")
	}
	if _, err := c.Push(t.Context(), identity, "", api.PushRequest{Reports: []api.PushReport{{ItemID: "i", LeaseID: "l", State: api.PushSucceeded}}}); err == nil {
		t.Fatal("empty key accepted")
	}
	if _, err := c.Push(t.Context(), identity, "key", api.PushRequest{Reports: []api.PushReport{{ItemID: "i", LeaseID: "l", State: api.PushSucceeded}}}); !errors.Is(err, nil) {
		t.Fatal(err)
	}
}
