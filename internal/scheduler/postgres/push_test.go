package postgres

import (
	"errors"
	"testing"
	"time"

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

func TestPushSettlesAndDeduplicatesReport(t *testing.T) {
	c, site := fixture(t)
	h := ready(t, c)
	submit(t, site, "push-success")
	d := reserveOne(t, c)
	identity := api.PullIdentity{ExecutorID: "node", SessionID: h.SessionID}
	report := api.PushRequest{Reports: []api.PushReport{{ItemID: d.Dispatch.TaskID, LeaseID: d.Dispatch.LeaseID, State: api.PushSucceeded, ActualUsage: api.ResourceVector{api.HTTPRequests: 1}, DurationMS: new(int64)}}}
	*report.Reports[0].DurationMS = 10
	response, err := c.Push(t.Context(), identity, "push-success-key", report)
	if err != nil || len(response.Accepted) != 1 {
		t.Fatalf("push = %+v %v", response, err)
	}
	duplicate, err := c.Push(t.Context(), identity, "push-duplicate-key", report)
	if err != nil || len(duplicate.Duplicate) != 1 {
		t.Fatalf("duplicate = %+v %v", duplicate, err)
	}
	var status string
	if err := c.db.QueryRowContext(t.Context(), `SELECT status FROM scheduler.tasks WHERE id=$1`, d.Dispatch.TaskID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != string(api.TaskSucceeded) {
		t.Fatalf("task status = %s", status)
	}
}

func TestPushRejectsLeaseMismatchPerItem(t *testing.T) {
	c, site := fixture(t)
	h := ready(t, c)
	submit(t, site, "push-mismatch")
	d := reserveOne(t, c)
	identity := api.PullIdentity{ExecutorID: "node", SessionID: h.SessionID}
	response, err := c.Push(t.Context(), identity, "push-mismatch-key", api.PushRequest{Reports: []api.PushReport{{ItemID: d.Dispatch.TaskID, LeaseID: "wrong", State: api.PushSucceeded}}})
	if err != nil || len(response.Rejected) != 1 || response.Rejected[0].Code != "LEASE_MISMATCH" {
		t.Fatalf("mismatch = %+v %v", response, err)
	}
}

func TestPushRetryableFailureQueuesTaskAgain(t *testing.T) {
	c, site := fixture(t)
	h := ready(t, c)
	ref := submit(t, site, "push-retry")
	d := reserveOne(t, c)
	retryAt := dbNow(t, c).Add(-time.Second)
	response, err := c.Push(t.Context(), api.PullIdentity{ExecutorID: "node", SessionID: h.SessionID}, "push-retry-key", api.PushRequest{Reports: []api.PushReport{{
		ItemID: ref.TaskID, LeaseID: d.Dispatch.LeaseID, State: api.PushRetryableFailed,
		ErrorCode: "TEMPORARY", RetryAt: &retryAt,
	}}})
	if err != nil || len(response.Accepted) != 1 {
		t.Fatalf("retry push = %+v %v", response, err)
	}
	var status string
	if err := c.db.QueryRowContext(t.Context(), `SELECT status FROM scheduler.tasks WHERE id=$1`, ref.TaskID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != string(api.TaskQueued) {
		t.Fatalf("retry task status = %s", status)
	}
}

func TestPushRejectsRetryAtOnSuccess(t *testing.T) {
	when := time.Now().UTC().Add(time.Minute)
	request := api.PushRequest{Reports: []api.PushReport{{ItemID: "i", LeaseID: "l", State: api.PushSucceeded, RetryAt: &when}}}
	if err := request.Validate(); err == nil {
		t.Fatal("success with retry_at accepted")
	}
}
