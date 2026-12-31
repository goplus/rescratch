package postgres

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

func TestCompactReserveReportAndLookupPaths(t *testing.T) {
	core, site := handoffCore(t)
	ctx := t.Context()
	if n, err := core.ReserveReadyBatch(ctx, ReserveOptions{Limit: 0}); err != nil || n != 0 {
		t.Fatalf("zero reserve = %d %v", n, err)
	}
	future := handoffSpec("future")
	future.Payload = json.RawMessage(`{"project_id":43}`)
	future.EligibleAt = time.Now().Add(time.Hour)
	if _, err := site.SubmitTask(ctx, future); err != nil {
		t.Fatal(err)
	}
	if n, err := core.ReserveReadyBatch(ctx, ReserveOptions{Limit: ReserveBatchSize + 1}); err != nil || n != 0 {
		t.Fatalf("future reserve = %d %v", n, err)
	}
	spec := handoffSpec("report")
	ref, err := site.SubmitTask(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := core.ReserveReadyBatch(ctx, ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatalf("reserve = %d %v", n, err)
	}
	identity := api.PullIdentity{ExecutorID: "executor-report", SessionID: "session-report"}
	pulled, err := core.Pull(ctx, identity, api.PullRequest{MaxItems: 1}, "report-pull")
	if err != nil || len(pulled.Items) != 1 || pulled.Items[0].ItemID != ref.TaskID {
		t.Fatalf("pull = %+v %v", pulled, err)
	}
	item := pulled.Items[0]
	if err = core.Report(ctx, api.ExecutionReport{DispatchID: item.DispatchID, LeaseID: item.LeaseID, SessionID: identity.SessionID, Sequence: 1, State: api.AttemptRunning, ActualUsage: api.ResourceVector{api.HTTPRequests: 1}}); err != nil {
		t.Fatal(err)
	}
	if err = core.Report(ctx, api.ExecutionReport{DispatchID: item.DispatchID, LeaseID: item.LeaseID, SessionID: identity.SessionID, Sequence: 2, State: api.AttemptSucceeded, ActualUsage: api.ResourceVector{api.HTTPRequests: 2}, ResultRef: "result/report"}); err != nil {
		t.Fatal(err)
	}
	if err = core.Report(ctx, api.ExecutionReport{DispatchID: item.DispatchID, LeaseID: item.LeaseID, SessionID: identity.SessionID, Sequence: 2, State: api.AttemptSucceeded, ActualUsage: api.ResourceVector{api.HTTPRequests: 2}}); !errors.Is(err, ErrStaleReport) {
		t.Fatalf("duplicate report = %v", err)
	}
	lookup, err := core.Lookup(ctx, item.DispatchID)
	if err != nil || lookup.Dispatch.TaskID != ref.TaskID || lookup.Dispatch.LeaseID != item.LeaseID {
		t.Fatalf("lookup = %+v %v", lookup, err)
	}
	if err := core.enqueueReady(nil); err != nil {
		t.Fatal(err)
	}
	snapshot, err := site.GetTask(ctx, ref.TaskID)
	if err != nil || snapshot.Status != api.TaskSucceeded || snapshot.WorkKey != "report" {
		t.Fatalf("snapshot=%+v err=%v", snapshot, err)
	}
	if _, err = site.WatchEvents(ctx, api.EventCursor{SubscriptionID: "handoff"}); err != nil {
		t.Fatal(err)
	}
	state, err := core.lockState(ctx, nil)
	if err != nil || state.LeaderEpoch != core.epoch.Load() {
		t.Fatalf("lock state = %+v %v", state, err)
	}
	if _, err = core.guardEpoch(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err = readRound(ctx, nil, state); err != nil {
		t.Fatal(err)
	}
	if err = core.refresh(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if core.ReadyQueue() == nil {
		t.Fatal("missing ready queue")
	}
}

func TestCompactRecoveryRetryAndFailurePaths(t *testing.T) {
	core, site := handoffCore(t)
	ctx := t.Context()
	ref, err := site.SubmitTask(ctx, handoffSpec("recover"))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := core.ReserveReadyBatch(ctx, ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	identity := api.PullIdentity{ExecutorID: "executor-recover", SessionID: "session-recover"}
	if _, err = core.Pull(ctx, identity, api.PullRequest{MaxItems: 1}, "recover-pull"); err != nil {
		t.Fatal(err)
	}
	if _, err = core.db.ExecContext(ctx, `UPDATE scheduler.tasks SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, ref.TaskID); err != nil {
		t.Fatal(err)
	}
	core.policy.MaxAttempts = 3
	if err = core.RecoverReadyLeases(ctx); err != nil {
		t.Fatal(err)
	}
	var status string
	if err = core.db.QueryRowContext(ctx, `SELECT status FROM scheduler.tasks WHERE id=$1`, ref.TaskID).Scan(&status); err != nil || status != string(api.TaskQueued) {
		t.Fatalf("retry status = %s %v", status, err)
	}
	if n, err := core.ReserveReadyBatch(ctx, ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if _, err = core.Pull(ctx, identity, api.PullRequest{MaxItems: 1}, "recover-pull-2"); err != nil {
		t.Fatal(err)
	}
	if _, err = core.db.ExecContext(ctx, `UPDATE scheduler.tasks SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, ref.TaskID); err != nil {
		t.Fatal(err)
	}
	core.policy.MaxAttempts = 1
	if err = core.RecoverReadyLeases(ctx); err != nil {
		t.Fatal(err)
	}
	var code string
	if err = core.db.QueryRowContext(ctx, `SELECT status,error_code FROM scheduler.tasks WHERE id=$1`, ref.TaskID).Scan(&status, &code); err != nil || status != string(api.TaskFailed) || code != "LEASE_EXPIRED" {
		t.Fatalf("failure status = %s/%s %v", status, code, err)
	}
	if err = core.Takeover(ctx); !errors.Is(err, ErrFenced) {
		t.Fatalf("second takeover = %v", err)
	}
}

func TestCompactPushAndCompatibilityHelpers(t *testing.T) {
	core, site := handoffCore(t)
	ctx := t.Context()
	ref, err := site.SubmitTask(ctx, handoffSpec("push-retry"))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := core.ReserveReadyBatch(ctx, ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	identity := api.PullIdentity{ExecutorID: "executor-push", SessionID: "session-push"}
	pulled, err := core.Pull(ctx, identity, api.PullRequest{MaxItems: 1}, "push-pull")
	if err != nil || len(pulled.Items) != 1 {
		t.Fatal(pulled, err)
	}
	item := pulled.Items[0]
	wrong, err := core.Push(ctx, identity, "push-wrong", api.PushRequest{Reports: []api.PushReport{{ItemID: ref.TaskID, LeaseID: "wrong", State: api.PushSucceeded}}})
	if err != nil || len(wrong.Rejected) != 1 || wrong.Rejected[0].Code != "LEASE_MISMATCH" {
		t.Fatalf("wrong push = %+v %v", wrong, err)
	}
	retryAt := time.Now().UTC().Add(-time.Second)
	retry, err := core.Push(ctx, identity, "push-retry", api.PushRequest{Reports: []api.PushReport{{ItemID: ref.TaskID, LeaseID: item.LeaseID, State: api.PushRetryableFailed, RetryAt: &retryAt}}})
	if err != nil || len(retry.Accepted) != 1 {
		t.Fatalf("retry push = %+v %v", retry, err)
	}
	if n, err := core.ReserveReadyBatch(ctx, ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	pulled, err = core.Pull(ctx, identity, api.PullRequest{MaxItems: 1}, "push-pull-2")
	if err != nil || len(pulled.Items) != 1 {
		t.Fatal(pulled, err)
	}
	accepted, err := core.Push(ctx, identity, "push-success", api.PushRequest{Reports: []api.PushReport{{ItemID: ref.TaskID, LeaseID: pulled.Items[0].LeaseID, State: api.PushSucceeded, ResultRef: "result/push"}}})
	if err != nil || len(accepted.Accepted) != 1 {
		t.Fatalf("success push = %+v %v", accepted, err)
	}
	successRequest := api.PushRequest{Reports: []api.PushReport{{ItemID: ref.TaskID, LeaseID: pulled.Items[0].LeaseID, State: api.PushSucceeded, ResultRef: "result/push"}}}
	if replay, err := core.Push(ctx, identity, "push-success", successRequest); err != nil || len(replay.Accepted) != 1 {
		t.Fatalf("push replay = %+v %v", replay, err)
	}
	if duplicate, err := core.Push(ctx, identity, "push-duplicate", successRequest); err != nil || len(duplicate.Duplicate) != 1 {
		t.Fatalf("push duplicate = %+v %v", duplicate, err)
	}
	conflictRequest := api.PushRequest{Reports: []api.PushReport{{ItemID: ref.TaskID, LeaseID: pulled.Items[0].LeaseID, State: api.PushCancelled}}}
	if conflict, err := core.Push(ctx, identity, "push-conflict", conflictRequest); err != nil || len(conflict.Rejected) != 1 || conflict.Rejected[0].Code != "REPORT_CONFLICT" {
		t.Fatalf("push conflict = %+v %v", conflict, err)
	}
	if core.rankTask(ctx, scheduler.Task{}, scheduler.Forecast{}) {
		t.Fatal("invalid task unexpectedly ranked")
	}
	if err = requireRelease(fakeSQLResult{affected: 1}, nil); err != nil {
		t.Fatal(err)
	}
	if err = requireRelease(fakeSQLResult{}, nil); err == nil {
		t.Fatal("nil release result accepted")
	}
	if err = requireRelease(nil, errors.New("write failed")); err == nil {
		t.Fatal("release write error accepted")
	}
}

type fakeSQLResult struct{ affected int64 }

func (f fakeSQLResult) LastInsertId() (int64, error) { return 0, nil }
func (f fakeSQLResult) RowsAffected() (int64, error) { return f.affected, nil }

func TestCompactReadyRecoveryAndNoopHelpers(t *testing.T) {
	core, site := handoffCore(t)
	ctx := t.Context()
	if _, err := site.SubmitTask(ctx, handoffSpec("restore")); err != nil {
		t.Fatal(err)
	}
	if n, err := core.ReserveReadyBatch(ctx, ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	other, err := NewCore(core.db, core.policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = other.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	if other.ReadyQueue().Depth() != 1 {
		t.Fatalf("restored depth = %d", other.ReadyQueue().Depth())
	}
	if err = other.restoreReady(ctx); err != nil {
		t.Fatal(err)
	}
	if err = other.enqueuePersistedReady(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestCompactReserveBatchAndFinalBatch(t *testing.T) {
	core, site := handoffCore(t)
	ctx := t.Context()
	first, err := site.SubmitTask(ctx, handoffSpec("reserve-batch"))
	if err != nil {
		t.Fatal(err)
	}
	deliveries, err := core.reserveBatch(ctx, ReserveOptions{Limit: 1})
	if err != nil || len(deliveries) != 1 || deliveries[0].Dispatch.TaskID != first.TaskID {
		t.Fatalf("reserve batch = %#v, %v", deliveries, err)
	}
	core.ready.Reset()
	if err := core.enqueueReady([]*scheduler.Delivery{nil, deliveries[0]}); err != nil {
		t.Fatal(err)
	}
	identity := api.PullIdentity{ExecutorID: "executor-final", SessionID: "session-final"}
	pulled, err := core.Pull(ctx, identity, api.PullRequest{MaxItems: 1}, "final-pull")
	if err != nil || len(pulled.Items) != 1 {
		t.Fatalf("pull final task = %#v, %v", pulled, err)
	}
	item := pulled.Items[0]
	final := api.ExecutionReport{
		DispatchID: item.DispatchID, LeaseID: item.LeaseID, SessionID: identity.SessionID,
		Sequence: 1, State: api.AttemptSucceeded, ActualUsage: api.ResourceVector{api.HTTPRequests: 1},
		Result: json.RawMessage(`{"ok":true}`),
	}
	if err := core.AcceptFinalBatch(ctx, identity.ExecutorID, []api.ExecutionReport{final}); err != nil {
		t.Fatal(err)
	}
	if err := core.AcceptFinalBatch(ctx, identity.ExecutorID, []api.ExecutionReport{{DispatchID: "", State: api.AttemptSucceeded}}); !errors.Is(err, ErrInvalidReport) {
		t.Fatalf("invalid final batch = %v", err)
	}
}

func TestCompactStoreTaskRoundTrip(t *testing.T) {
	core, site := handoffCore(t)
	ref, err := site.SubmitTask(t.Context(), handoffSpec("store-round-trip"))
	if err != nil {
		t.Fatal(err)
	}
	task, err := (Store{DB: core.db}).Task(t.Context(), ref.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	if task.ID != ref.TaskID || task.Spec.WorkKey != "store-round-trip" || task.Spec.Group != "scratch-discovery" || task.Status != api.TaskQueued {
		t.Fatalf("stored task = %+v", task)
	}
}

func TestCompactCommitReports(t *testing.T) {
	core, site := handoffCore(t)
	ref, err := site.SubmitTask(t.Context(), handoffSpec("commit-report"))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := core.ReserveReadyBatch(t.Context(), ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatalf("reserve = %d, %v", n, err)
	}
	identity := api.PullIdentity{ExecutorID: "executor-commit", SessionID: "session-commit"}
	pulled, err := core.Pull(t.Context(), identity, api.PullRequest{MaxItems: 1}, "commit-pull")
	if err != nil || len(pulled.Items) != 1 {
		t.Fatalf("pull = %#v, %v", pulled, err)
	}
	item := pulled.Items[0]
	report := api.ExecutionReport{DispatchID: item.DispatchID, LeaseID: item.LeaseID, SessionID: identity.SessionID, Sequence: 1, State: api.AttemptRunning}
	if err := core.commitReports(t.Context(), []api.ExecutionReport{report}, identity.ExecutorID, api.PushSucceeded); err != nil {
		t.Fatal(err)
	}
	var status api.TaskStatus
	if err := core.db.QueryRowContext(t.Context(), `SELECT status FROM scheduler.tasks WHERE id=$1`, ref.TaskID).Scan(&status); err != nil || status != api.TaskRunning {
		t.Fatalf("status = %s, %v", status, err)
	}
}
