package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"sync/atomic"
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

func TestCompactValidationBranches(t *testing.T) {
	if _, err := NewCore(nil, testPolicy()); err == nil {
		t.Fatal("nil 数据库未被拒绝")
	}
	bad := testPolicy()
	bad.LeaseTTL = 0
	if _, err := NewCore(&sql.DB{}, bad); err == nil {
		t.Fatal("无效租期未被拒绝")
	}
	bad = testPolicy()
	bad.MaxAttempts = -1
	if _, err := NewCore(&sql.DB{}, bad); err == nil {
		t.Fatal("负重试次数未被拒绝")
	}
	bad = testPolicy()
	bad.Types["kind"] = scheduler.TypePolicy{ResourcePoolIDs: []string{"x", "x"}}
	if _, err := NewCore(&sql.DB{}, bad); err == nil {
		t.Fatal("重复资源池未被拒绝")
	}
	c := &Core{epoch: atomic.Int64{}}
	c.epoch.Store(1)
	if err := c.Takeover(context.Background()); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if _, err := c.Site("", ""); err == nil {
		t.Fatal("空站点未被拒绝")
	}
	s, _ := newSite(&sql.DB{}, &bad, "site", "sub")
	if _, err := s.GetTask(context.Background(), "bad"); err == nil {
		t.Fatal("非法任务编号未被拒绝")
	}
	if _, err := s.WatchEvents(context.Background(), api.EventCursor{}); err == nil {
		t.Fatal("非法事件订阅未被拒绝")
	}
	if _, err := c.ReserveReadyBatch(context.Background(), ReserveOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.RefillReady(context.Background(), -1, 0, 1, 1); err == nil {
		t.Fatal("非法水位未被拒绝")
	}
	if err := c.Report(context.Background(), api.ExecutionReport{}); err == nil {
		t.Fatal("非法回执未被拒绝")
	}
	if err := c.AcceptFinalBatch(context.Background(), "", nil); err == nil {
		t.Fatal("空终态批次未被拒绝")
	}
}

func TestCompactNoopCompatibilityHelpers(t *testing.T) {
	b := &settlement{samples: map[sampleKey]correction{}, pools: map[string]scheduler.ResourcePool{}}
	b.sample(api.TaskSpec{TaskType: "kind", EstimatedDurationMS: ptr(1), EstimatedUsage: api.ResourceVector{api.HTTPRequests: 1}}, api.ExecutionReport{DurationMS: ptr(1), ActualUsage: api.ResourceVector{api.HTTPRequests: 1}})
	if err := b.flushSamples(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readForecasts(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := windowsDue(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if err := rollWindows(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if err := advanceWindows(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if err := b.chargePools(context.Background(), nil, dispatchRecord{}, nil, api.ExecutionReport{}); err != nil {
		t.Fatal(err)
	}
}

func TestCompactBatchHelperBranches(t *testing.T) {
	sums := make(deltas)
	sums.add("normal", 2, 3)
	sums.add("normal", 4, 5)
	if got := sums["normal"]; got.release != 6 || got.charge != 8 {
		t.Fatalf("normal delta = %+v", got)
	}
	sums.add("overflow", math.MaxInt64, 0)
	sums.add("overflow", 1, 0)
	if got := sums["overflow"]; got.release != -1 {
		t.Fatalf("overflow delta = %+v", got)
	}
	for _, tc := range []struct {
		err  error
		want string
	}{
		{&api.PermanentRejectError{Code: "INVALID_TASK"}, "INVALID_TASK"},
		{&api.QueueFullError{Code: "QUEUE_FULL"}, "QUEUE_FULL"},
		{errors.New("database unavailable"), "TEMPORARY_ERROR"},
	} {
		if got := batchRejectCode(tc.err); got != tc.want {
			t.Fatalf("reject code = %q, want %q", got, tc.want)
		}
	}
	for _, tc := range []struct {
		err  error
		want string
	}{
		{scheduler.ErrUnknownGroup, "UNKNOWN_GROUP"},
		{scheduler.ErrUnknownTaskType, "UNKNOWN_TASK_TYPE"},
		{errors.New("bad payload"), "INVALID_TASK"},
	} {
		if got := validationRejectCode(tc.err); got != tc.want {
			t.Fatalf("validation code = %q, want %q", got, tc.want)
		}
	}
}

func TestCompactConfigurationStorageIsReadOnly(t *testing.T) {
	store := Store{}
	if _, err := store.Group(t.Context(), "scratch-discovery"); err == nil {
		t.Fatal("group unexpectedly loaded from database")
	}
	if _, err := store.Pool(t.Context(), "scratch-daily"); err == nil {
		t.Fatal("pool unexpectedly loaded from database")
	}
}

func TestCompactPullRollbackAndObserverPaths(t *testing.T) {
	core := &Core{ready: scheduler.NewReadyQueue()}
	item := scheduler.ReadyItem{ItemID: "rollback", LeaseID: "lease", DispatchID: "dispatch", AttemptID: "attempt", TaskType: "kind", Payload: json.RawMessage(`{"id":1}`)}
	if err := core.ready.Push(item); err != nil {
		t.Fatal(err)
	}
	identity := api.PullIdentity{ExecutorID: "executor", SessionID: "session"}
	response, err := core.ready.Pull(t.Context(), identity, api.PullRequest{MaxItems: 1}, "rollback-key")
	if err != nil || len(response.Items) != 1 {
		t.Fatalf("ready pull = %#v, %v", response, err)
	}
	core.forgetPull(identity, "rollback-key", response)
	if core.ready.Depth() != 1 {
		t.Fatalf("rollback depth = %d", core.ready.Depth())
	}
	marked := false
	observer(func(string, time.Time) { marked = true }).mark("reserve", time.Now())
	if !marked {
		t.Fatal("observer was not called")
	}
}

func TestCompactRefillWatermarkBranches(t *testing.T) {
	db, err := sql.Open("postgres", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	core := &Core{db: db, ready: scheduler.NewReadyQueue()}
	if got, err := core.RefillReady(t.Context(), 0, 1, 1, 1); err != nil || got != 0 {
		t.Fatalf("zero low watermark = %d, %v", got, err)
	}
	if err := core.ready.Push(scheduler.ReadyItem{ItemID: "ready", LeaseID: "lease", DispatchID: "dispatch", AttemptID: "attempt", TaskType: "kind", Payload: json.RawMessage(`{"id":1}`)}); err != nil {
		t.Fatal(err)
	}
	if got, err := core.RefillReady(t.Context(), 1, 2, 1, 2); err != nil || got != 0 {
		t.Fatalf("full queue = %d, %v", got, err)
	}
}

type snapshotScanner struct{ values []any }

func (s snapshotScanner) Scan(dest ...any) error {
	for i, target := range dest {
		value := reflect.ValueOf(target).Elem()
		if s.values[i] == nil {
			value.Set(reflect.Zero(value.Type()))
		} else {
			value.Set(reflect.ValueOf(s.values[i]))
		}
	}
	return nil
}

type snapshotScanError struct{}

func (snapshotScanError) Scan(...any) error { return errors.New("scan failed") }

func TestCompactSnapshotScanning(t *testing.T) {
	now := time.Now().UTC()
	duration := int64(42)
	v, err := scanTaskSnapshot(snapshotScanner{values: []any{
		"task", "work", "kind", "group", []byte(`{"project_id":1}`), api.TaskSucceeded, &now,
		[]byte(`{"http_requests":2}`), "result", "", []byte(`{"ok":true}`), &duration,
	}})
	if err != nil || v.TaskID != "task" || v.ActualUsage[api.HTTPRequests] != 2 || string(v.Facts) != `{"ok":true}` {
		t.Fatalf("snapshot = %+v, %v", v, err)
	}
	if _, err := scanTaskSnapshot(snapshotScanner{values: []any{
		"task", "work", "kind", "group", []byte(`{}`), api.TaskSucceeded, nil,
		[]byte(`{"http_requests":`), "", "", nil, nil,
	}}); err == nil {
		t.Fatal("accepted invalid usage JSON")
	}
	if _, err := scanTaskSnapshot(snapshotScanError{}); err == nil {
		t.Fatal("accepted scanner error")
	}
}
