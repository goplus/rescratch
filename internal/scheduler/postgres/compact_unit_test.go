package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

func testPolicy() scheduler.Policy {
	return scheduler.Policy{LeaseTTL: time.Minute, Types: map[string]scheduler.TypePolicy{"kind": {Defaults: scheduler.Estimate{DurationMS: 1}}}, Capacities: map[string]scheduler.Estimate{"group": {DurationMS: 1}}}
}

func TestCompactInputValidation(t *testing.T) {
	db, err := sql.Open("postgres", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	c, err := NewCore(db, testPolicy())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Pull(context.Background(), api.PullIdentity{}, api.PullRequest{MaxItems: 1}, "k"); err == nil {
		t.Fatal("接受了空领取身份")
	}
	if _, err = c.Pull(context.Background(), api.PullIdentity{ExecutorID: "e", SessionID: "s"}, api.PullRequest{}, "k"); err == nil {
		t.Fatal("接受了空领取请求")
	}
	if _, err = c.Push(context.Background(), api.PullIdentity{}, "k", api.PushRequest{}); err == nil {
		t.Fatal("接受了空回执")
	}
	if _, err = c.Site("", "s"); err == nil {
		t.Fatal("接受了空站点身份")
	}
}

func TestCompactReportValidation(t *testing.T) {
	valid := api.ExecutionReport{DispatchID: "d", LeaseID: "l", SessionID: "s", Sequence: 1, State: api.AttemptRunning, ActualUsage: api.ResourceVector{api.HTTPRequests: 1}}
	if err := validateReport(valid); err != nil {
		t.Fatal(err)
	}
	cases := []api.ExecutionReport{{}, valid, valid}
	cases[1].Sequence = 0
	cases[2].ActualUsage = api.ResourceVector{"bad": 1}
	for _, r := range cases {
		if err := validateReport(r); err == nil {
			t.Fatal("接受了非法回执")
		}
	}
}

func TestCompactPushCodes(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code string
	}{{ErrPushConflict, "REPORT_CONFLICT"}, {ErrStaleReport, "LEASE_MISMATCH"}, {sql.ErrNoRows, "ITEM_NOT_FOUND"}, {errors.New("x"), "INVALID_REPORT"}} {
		if got := pushCode(tc.err); got != tc.code {
			t.Fatalf("%v -> %s", tc.err, got)
		}
	}
}

func TestCompactTaskResultPayload(t *testing.T) {
	v := api.TaskResult{Facts: json.RawMessage(`{"ok":true}`), ActualUsage: api.ResourceVector{api.HTTPRequests: 2}}
	if !json.Valid(v.Facts) || v.ActualUsage[api.HTTPRequests] != 2 {
		t.Fatal(v)
	}
}
