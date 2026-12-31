package postgres

import (
	"encoding/json"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/scheduler/siteconfig"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func handoffCore(t *testing.T) (*Core, api.Site) {
	t.Helper()
	db := testpostgres.New(t, "../../../migrations")
	loaded, err := config.LoadScheduler("../../../config/scheduler.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err = Bootstrap(t.Context(), db, siteconfig.FromConfig(loaded)); err != nil {
		t.Fatal(err)
	}
	policy, err := PolicyFromConfig(loaded, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	core, err := NewCore(db, policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = core.Takeover(t.Context()); err != nil {
		t.Fatal(err)
	}
	site, err := core.Site("scratch", "handoff")
	if err != nil {
		t.Fatal(err)
	}
	return core, site
}

func handoffSpec(key string) api.TaskSpec {
	return api.TaskSpec{
		Submitter: "scratch", WorkKey: key, TaskType: string(api.ProjectMetadata), Group: "scratch-discovery",
		ExpectedValue: 1, Payload: json.RawMessage(`{"project_id":42}`),
		EstimatedUsage: api.ResourceVector{api.HTTPRequests: 1, api.DownloadBytes: 1, api.UploadBytes: 1, api.WorkerMS: 1},
		EligibleAt:     time.Now().Add(-time.Second),
	}
}

func TestBatchSubmitReportsPartialResultsAndCapacity(t *testing.T) {
	core, client := handoffCore(t)
	core.policy.QueueCaps["scratch-discovery"] = 1
	batch := client.(api.BatchSite)
	dbSite := client.(*site)
	if _, err := batch.BatchSubmit(t.Context(), api.BatchSubmitRequest{}); err == nil {
		t.Fatal("accepted invalid batch request")
	}
	badPayload := handoffBatchSpec("bad-payload")
	badPayload.Payload = json.RawMessage(`{"broken"`)
	invalid, err := batch.BatchSubmit(t.Context(), api.BatchSubmitRequest{Group: "scratch-discovery", TaskType: string(api.ProjectMetadata), Items: []api.BatchSubmitTask{badPayload}})
	if err != nil || len(invalid.Items) != 1 || invalid.Items[0].Code != "INVALID_TASK" {
		t.Fatalf("invalid payload = %+v, %v", invalid, err)
	}
	unknownGroup, err := batch.BatchSubmit(t.Context(), api.BatchSubmitRequest{Group: "missing-group", TaskType: string(api.ProjectMetadata), Items: []api.BatchSubmitTask{handoffBatchSpec("unknown-group")}})
	if err != nil || len(unknownGroup.Items) != 1 || unknownGroup.Items[0].Code != "UNKNOWN_GROUP" {
		t.Fatalf("unknown group = %+v, %v", unknownGroup, err)
	}
	unknownType, err := batch.BatchSubmit(t.Context(), api.BatchSubmitRequest{Group: "scratch-discovery", TaskType: "missing.task.v1", Items: []api.BatchSubmitTask{handoffBatchSpec("unknown-type")}})
	if err != nil || len(unknownType.Items) != 1 || unknownType.Items[0].Code != "UNKNOWN_TASK_TYPE" {
		t.Fatalf("unknown type = %+v, %v", unknownType, err)
	}
	if remaining, retry, err := dbSite.capacitySnapshot(t.Context(), "unbounded"); err != nil || remaining != nil || retry != 0 {
		t.Fatalf("unbounded capacity = %v/%d/%v", remaining, retry, err)
	}
	if remaining, bounded, err := dbSite.queueCapacity(t.Context(), core.db, "unbounded"); err != nil || bounded || remaining != 0 {
		t.Fatalf("unbounded queue capacity = %d/%v/%v", remaining, bounded, err)
	}
	one, two := handoffBatchSpec("one"), handoffBatchSpec("two")
	response, err := batch.BatchSubmit(t.Context(), api.BatchSubmitRequest{Group: "scratch-discovery", TaskType: string(api.ProjectMetadata), Items: []api.BatchSubmitTask{one, two}})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Items) != 2 || response.Items[0].Status != "accepted" || response.Items[1].Code != "QUEUE_FULL" || response.RemainingCapacity == nil || *response.RemainingCapacity != 0 {
		t.Fatalf("unexpected batch response: %+v", response)
	}
	replay, err := batch.BatchSubmit(t.Context(), api.BatchSubmitRequest{Group: "scratch-discovery", TaskType: string(api.ProjectMetadata), Items: []api.BatchSubmitTask{one}})
	if err != nil || len(replay.Items) != 1 || replay.Items[0].Status != "reused" {
		t.Fatalf("replay=%+v err=%v", replay, err)
	}
	duplicate, err := batch.BatchSubmit(t.Context(), api.BatchSubmitRequest{Group: "scratch-discovery", TaskType: string(api.ProjectMetadata), Items: []api.BatchSubmitTask{handoffBatchSpec("dup"), handoffBatchSpec("dup")}})
	if err != nil || len(duplicate.Items) != 2 || duplicate.Items[0].Code != "INPUT_CONFLICT" || duplicate.Items[1].Code != "INPUT_CONFLICT" {
		t.Fatalf("duplicate=%+v err=%v", duplicate, err)
	}
}

func TestResultsPullAckAndReplay(t *testing.T) {
	core, site := handoffCore(t)
	batch := site.(api.BatchSite)
	response, err := batch.BatchSubmit(t.Context(), api.BatchSubmitRequest{Group: "scratch-discovery", TaskType: string(api.ProjectMetadata), Items: []api.BatchSubmitTask{handoffBatchSpec("result")}})
	if err != nil || response.Items[0].TaskID == "" {
		t.Fatalf("submit=%+v err=%v", response, err)
	}
	id := response.Items[0].TaskID
	missing, err := batch.AckResults(t.Context(), api.ResultsAckRequest{TaskIDs: []string{"00000000-0000-0000-0000-000000000099"}})
	if err != nil || len(missing.Items) != 1 || missing.Items[0].Code != "NOT_FOUND" {
		t.Fatalf("missing ack=%+v err=%v", missing, err)
	}
	nonTerminal, err := batch.AckResults(t.Context(), api.ResultsAckRequest{TaskIDs: []string{id}})
	if err != nil || len(nonTerminal.Items) != 1 || nonTerminal.Items[0].Code != "NOT_TERMINAL" {
		t.Fatalf("non-terminal ack=%+v err=%v", nonTerminal, err)
	}
	if n, err := core.ReserveReadyBatch(t.Context(), ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatalf("reserve=%d err=%v", n, err)
	}
	identity := api.PullIdentity{ExecutorID: "executor-a", SessionID: "session-a"}
	pulled, err := core.Pull(t.Context(), identity, api.PullRequest{MaxItems: 1}, "handoff-pull")
	if err != nil || len(pulled.Items) != 1 {
		t.Fatalf("pull=%+v err=%v", pulled, err)
	}
	if _, err = core.Push(t.Context(), identity, "handoff-push", api.PushRequest{Reports: []api.PushReport{{ItemID: id, LeaseID: pulled.Items[0].LeaseID, State: api.PushSucceeded, ResultRef: "result/42"}}}); err != nil {
		t.Fatal(err)
	}
	results, err := batch.PullResults(t.Context(), api.ResultsPullRequest{Limit: 10})
	if err != nil || len(results.Items) != 1 || results.Items[0].TaskID != id || results.Items[0].Status != api.TaskSucceeded {
		t.Fatalf("results=%+v err=%v", results, err)
	}
	acked, err := batch.AckResults(t.Context(), api.ResultsAckRequest{TaskIDs: []string{id}})
	if err != nil || len(acked.Items) != 1 || acked.Items[0].Status != "acked" {
		t.Fatalf("acked=%+v err=%v", acked, err)
	}
	again, err := batch.AckResults(t.Context(), api.ResultsAckRequest{TaskIDs: []string{id}})
	if err != nil || len(again.Items) != 1 || again.Items[0].Status != "already_acked" {
		t.Fatalf("again=%+v err=%v", again, err)
	}
	results, err = batch.PullResults(t.Context(), api.ResultsPullRequest{Limit: 10})
	if err != nil || len(results.Items) != 0 {
		t.Fatalf("results after ack=%+v err=%v", results, err)
	}
}

func handoffBatchSpec(key string) api.BatchSubmitTask {
	spec := handoffSpec(key)
	return api.BatchSubmitTask{WorkKey: spec.WorkKey, Payload: spec.Payload, ExpectedValue: spec.ExpectedValue, EstimatedUsage: spec.EstimatedUsage, EstimatedDurationMS: spec.EstimatedDurationMS, EligibleAt: spec.EligibleAt, DueAt: spec.DueAt, ExpiresAt: spec.ExpiresAt}
}
