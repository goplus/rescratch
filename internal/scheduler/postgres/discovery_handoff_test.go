package postgres

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	client "github.com/goplus/rescratch/api/scheduler/client"
	schedulerhttp "github.com/goplus/rescratch/internal/scheduler/http"
)

func projectItem(key string, id int) api.BatchSubmitTask {
	item := handoffBatchSpec(key)
	item.Payload = json.RawMessage(fmt.Sprintf(`{"project_id":%d}`, id))
	return item
}

func submitProjects(t *testing.T, b api.BatchSite, group, mode string, items ...api.BatchSubmitTask) api.BatchSubmitResponse {
	t.Helper()
	out, err := b.BatchSubmit(t.Context(), api.BatchSubmitRequest{Group: group, TaskType: string(api.ProjectMetadata), Admission: mode, Items: items})
	if err != nil || len(out.Items) != len(items) {
		t.Fatalf("submit=%+v err=%v", out, err)
	}
	return out
}

func TestDiscoveryPrefixAndReplay(t *testing.T) {
	c, s := handoffCore(t)
	b := s.(api.BatchSite)
	ctx := t.Context()
	a, bad, z := projectItem("101", 101), projectItem("100", 0), projectItem("98", 98)
	submit := func(mode string, items ...api.BatchSubmitTask) api.BatchSubmitResponse {
		return submitProjects(t, b, "scratch-discovery", mode, items...)
	}
	out := submit("prefix", a, bad, z)
	if out.AcceptedCount != 1 || out.Items[0].Status != "accepted" || out.Items[1].Code != "INVALID_TASK" || out.Items[2].Status != "not_attempted" || out.Items[2].TaskID != "" {
		t.Fatal(out)
	}
	conflict := projectItem("101", 100)
	if r := submit("prefix", conflict, z); r.AcceptedCount != 0 || r.Items[0].Code != "INPUT_CONFLICT" || r.Items[1].Status != "not_attempted" {
		t.Fatal(r)
	}
	r := submit("independent", a, bad, z)
	if r.AcceptedCount != 2 || r.Items[0].Status != "reused" || r.Items[2].Status != "accepted" {
		t.Fatal(r)
	}
	if _, err := c.db.ExecContext(ctx, "UPDATE scheduler.tasks SET status='succeeded',finished_at=now()"); err != nil {
		t.Fatal(err)
	}
	pull := func() string {
		page, err := b.PullResults(ctx, api.ResultsPullRequest{Limit: 1})
		if err != nil || len(page.Items) != 1 {
			t.Fatal(page, err)
		}
		return page.Items[0].TaskID
	}
	first, second := pull(), pull()
	if first == second || pull() != first {
		t.Fatal("unconfirmed results did not rotate")
	}
	next := projectItem("rescan", 101)
	if v := submitProjects(t, b, "scratch-rescan", "prefix", next); v.Items[0].Code != "IN_FLIGHT" {
		t.Fatal(v)
	}
	id := out.Items[0].TaskID
	ack := api.ResultsAckRequest{TaskIDs: []string{id, "invalid"}}
	checkAck := func(want string) {
		result, err := b.AckResults(ctx, ack)
		if err != nil || len(result.Items) != 2 || result.Items[0].Status != want || result.Items[1].Code != "NOT_FOUND" {
			t.Fatal(result, err)
		}
	}
	checkAck("acked")
	fresh, err := NewCore(c.db, c.policy)
	if err != nil {
		t.Fatal(err)
	}
	if err = fresh.Takeover(ctx); err != nil {
		t.Fatal(err)
	}
	client, err := fresh.Site("scratch", "handoff")
	if err != nil {
		t.Fatal(err)
	}
	b = client.(api.BatchSite)
	checkAck("already_acked")
	if pull() != r.Items[2].TaskID {
		t.Fatal("lost unconfirmed result")
	}
	if v := submitProjects(t, b, "scratch-rescan", "prefix", next); v.AcceptedCount != 1 {
		t.Fatal(v)
	}
	if v := submit("prefix", a, z); v.AcceptedCount != 0 || v.Items[0].Status != "already_acked" || v.Items[0].TaskID != id || v.Items[1].Status != "not_attempted" {
		t.Fatal(v)
	}
	checkAck("already_acked")
	if v := submitProjects(t, b, "scratch-rescan", "prefix", next); v.Items[0].Status != "reused" {
		t.Fatal(v)
	}
	if err = fresh.CleanupAcknowledged(ctx); err != nil {
		t.Fatal(err)
	}
	checkAck("already_acked")
	a.EligibleAt = time.Now().Add(-2 * replayWindow)
	if _, err = c.db.ExecContext(ctx, "UPDATE scheduler.tasks SET eligible_at=$1,result_accepted_at=$1 WHERE id=$2", a.EligibleAt, id); err != nil {
		t.Fatal(err)
	}
	if err = fresh.CleanupAcknowledged(ctx); err != nil {
		t.Fatal(err)
	}
	if v := submit("prefix", a); v.Items[0].Code != "REPLAY_EXPIRED" {
		t.Fatal(v)
	}
}

func TestDiscoveryConcurrentGroups(t *testing.T) {
	c, _ := handoffCore(t)
	var wg sync.WaitGroup
	var responses [2]api.BatchSubmitResponse
	var errs [2]error
	for i, g := range []string{"scratch-refresh", "scratch-rescan"} {
		s, err := c.Site("scratch", g)
		if err != nil {
			t.Fatal(err)
		}
		wg.Go(func() {
			responses[i], errs[i] = s.(api.BatchSite).BatchSubmit(t.Context(), api.BatchSubmitRequest{Group: g, TaskType: string(api.ProjectMetadata), Items: []api.BatchSubmitTask{projectItem(g, 42)}})
		})
	}
	wg.Wait()
	var accepted, blocked int
	for i, r := range responses {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		accepted += r.AcceptedCount
		if r.Items[0].Code == "IN_FLIGHT" {
			blocked++
		}
	}
	if accepted != 1 || blocked != 1 {
		t.Fatal(responses)
	}
}

func TestDiscoveryFullBatch(t *testing.T) {
	c, s := handoffCore(t)
	b := s.(api.BatchSite)
	c.policy.QueueCaps["scratch-discovery"] = 2000
	items := make([]api.BatchSubmitTask, 2000)
	for i := range items {
		items[i] = projectItem(fmt.Sprint(i+1), i+1)
	}
	r := submitProjects(t, b, "scratch-discovery", "prefix", items...)
	if r.AcceptedCount != 2000 || *r.RemainingCapacity != 0 {
		t.Fatal(r.AcceptedCount)
	}
	if _, err := c.db.ExecContext(t.Context(), "UPDATE scheduler.tasks SET status='failed',finished_at=now()"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		page, err := b.PullResults(t.Context(), api.ResultsPullRequest{Limit: 1000})
		if err != nil || len(page.Items) != 1000 {
			t.Fatal(len(page.Items), err)
		}
		var ids []string
		for _, v := range page.Items {
			ids = append(ids, v.TaskID)
		}
		ack, err := b.AckResults(t.Context(), api.ResultsAckRequest{TaskIDs: ids})
		if err != nil || len(ack.Items) != 1000 {
			t.Fatal(len(ack.Items), err)
		}
		for i, item := range ack.Items {
			if item.Status != "acked" || item.TaskID != ids[i] {
				t.Fatal(item)
			}
		}
	}
}

func TestDiscoveryHTTPAdmission(t *testing.T) {
	c, _ := handoffCore(t)
	ctx := t.Context()
	s, err := OpenSite(ctx, c.db, "scratch", "discovery")
	if err != nil {
		t.Fatal(err)
	}
	const token = "local-test-site-token"
	h, err := schedulerhttp.NewHandler(s, token)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	sdk, err := client.NewClient(server.URL, token, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	first := projectItem("first", 42)
	r := submitProjects(t, sdk, "scratch-discovery", "prefix", first, projectItem("dup", 42), projectItem("later", 43))
	if r.AcceptedCount != 1 || r.Items[1].Code != "IN_FLIGHT" || r.Items[2].Status != "not_attempted" {
		t.Fatal(r)
	}
	var busy *api.QueueFullError
	if _, err = sdk.SubmitTask(ctx, handoffSpec("single")); !errors.As(err, &busy) || busy.Code != "IN_FLIGHT" {
		t.Fatal(err)
	}
	other, err := c.Site("other", "other")
	if err != nil {
		t.Fatal(err)
	}
	if v := submitProjects(t, other.(api.BatchSite), "scratch-discovery", "prefix", first); v.AcceptedCount != 1 {
		t.Fatal(v)
	}
	if _, err = c.db.ExecContext(ctx, "UPDATE scheduler.tasks SET status='failed',finished_at=now()"); err != nil {
		t.Fatal(err)
	}
	page, err := sdk.PullResults(ctx, api.ResultsPullRequest{Limit: 10})
	if err != nil || len(page.Items) != 1 || page.Items[0].TaskID != r.Items[0].TaskID {
		t.Fatal(page, err)
	}
	ids := api.ResultsAckRequest{TaskIDs: []string{r.Items[0].TaskID}}
	if ack, err := other.(api.BatchSite).AckResults(ctx, ids); err != nil || ack.Items[0].Code != "NOT_FOUND" {
		t.Fatal(ack, err)
	}
	if ack, err := sdk.AckResults(ctx, ids); err != nil || ack.Items[0].Status != "acked" {
		t.Fatal(ack, err)
	}
}

func TestResultRotationIsReadOnlyAndBounded(t *testing.T) {
	c, s := handoffCore(t)
	b := s.(api.BatchSite)
	ctx := t.Context()
	finish := func(id int) {
		r := submitProjects(t, b, "scratch-discovery", "prefix", projectItem(fmt.Sprint(id), id))
		if _, err := c.db.ExecContext(ctx, "UPDATE scheduler.tasks SET status='succeeded',finished_at=clock_timestamp() WHERE id=$1", r.Items[0].TaskID); err != nil {
			t.Fatal(err)
		}
	}
	finish(1)
	finish(2)
	pull := func(client api.BatchSite) string {
		p, err := client.PullResults(ctx, api.ResultsPullRequest{Limit: 1})
		if err != nil || len(p.Items) != 1 {
			t.Fatal(p, err)
		}
		return p.Items[0].WorkKey
	}
	batchSQL(t, c, `CREATE FUNCTION reject_rewrite() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'result delivery must be read only'; END $$;
 CREATE TRIGGER reject_rewrite BEFORE UPDATE ON scheduler.tasks FOR EACH ROW
 WHEN (OLD.status='succeeded') EXECUTE FUNCTION reject_rewrite()`)
	for i, want := range []string{"1", "2", "1", "2", "3"} {
		if got := pull(b); got != want {
			t.Fatalf("got %s, want %s", got, want)
		}
		finish(i + 3)
	}
	other, err := c.Site("scratch", "restart")
	if err != nil {
		t.Fatal(err)
	}
	if got := pull(other.(api.BatchSite)); got != "1" {
		t.Fatal(got)
	}
}
