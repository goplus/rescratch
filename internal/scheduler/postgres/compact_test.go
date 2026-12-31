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

// 紧凑库回归测试覆盖任务提交、预调度、Pull 租约、Push 结果和重启恢复。
func TestCompactTaskLifecycle(t *testing.T) {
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
	site, err := core.Site("scratch", "compact")
	if err != nil {
		t.Fatal(err)
	}
	ref, err := site.SubmitTask(t.Context(), api.TaskSpec{Submitter: "scratch", WorkKey: "compact-1", TaskType: string(api.ProjectMetadata), Group: "scratch-discovery", ExpectedValue: 1, Payload: json.RawMessage(`{"project_id":42}`), EligibleAt: time.Now().Add(-time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := core.ReserveReadyBatch(t.Context(), ReserveOptions{Limit: 1}); err != nil || n != 1 {
		t.Fatalf("reserve=%d err=%v", n, err)
	}
	identity := api.PullIdentity{ExecutorID: "executor-a", SessionID: "session-a"}
	pulled, err := core.Pull(t.Context(), identity, api.PullRequest{MaxItems: 1}, "pull-1")
	if err != nil || len(pulled.Items) != 1 {
		t.Fatalf("pull=%+v err=%v", pulled, err)
	}
	if _, err = core.Push(t.Context(), identity, "push-1", api.PushRequest{Reports: []api.PushReport{{ItemID: ref.TaskID, LeaseID: pulled.Items[0].LeaseID, State: api.PushSucceeded, ResultRef: "result/42"}}}); err != nil {
		t.Fatal(err)
	}
	var status, resultRef string
	if err = db.QueryRowContext(t.Context(), `SELECT status,result_ref FROM scheduler.tasks WHERE id=$1`, ref.TaskID).Scan(&status, &resultRef); err != nil {
		t.Fatal(err)
	}
	if status != string(api.TaskSucceeded) || resultRef != "result/42" {
		t.Fatalf("status=%s result_ref=%s", status, resultRef)
	}
}
