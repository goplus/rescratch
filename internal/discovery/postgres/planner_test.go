package postgres_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	sc "github.com/goplus/rescratch/api/scheduler/client"
	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/discovery/coreclient"
)

func TestPlannerCycle(t *testing.T) {
	s, _, _ := setup(t, 3)
	ctx := t.Context()
	now := clock
	var mu sync.Mutex
	var results []sc.ResultItem
	ackLost := true
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer site-token-12345678" {
			t.Error("invalid identity")
		}
		enc := json.NewEncoder(w)
		switch r.URL.Path {
		case "/internal/v1/scheduler/tasks:batchSubmit":
			calls++
			var body sc.BatchSubmission
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
				return
			}
			n := len(body.Items)
			if calls == 1 && (n != 3 || body.Admission != "prefix") || calls > 1 && (n != 1 || body.Admission != "independent") {
				t.Errorf("bad request %#v", body)
			}
			reply := sc.BatchReply{Group: body.Group, AcceptedCount: &n}
			for _, v := range body.Items {
				var payload struct {
					ID   int64  `json:"project_id"`
					Mode string `json:"mode"`
				}
				if err := json.Unmarshal(v.Payload, &payload); err != nil {
					t.Error(err)
				}
				task := fmt.Sprintf("t%d-%d", calls, payload.ID)
				reply.Items = append(reply.Items, sc.ItemReply{ID: task, Key: v.Key, Status: "accepted"})
				outcome := "saved"
				if payload.ID == 2 || calls >= 3 {
					outcome = "inaccessible"
				}
				facts, _ := json.Marshal(map[string]any{"version": 1, "outcome": outcome, "observed_at": v.EligibleAt, "changes": map[string]any{"source_changed": false, "sample_interval_seconds": 86400, "views_delta": 0, "loves_delta": 0, "favorites_delta": 0}})
				item := sc.ResultItem{ID: task, Key: v.Key, Project: payload.ID, Mode: payload.Mode, Status: "succeeded", Finished: v.EligibleAt, Facts: facts}
				if payload.ID == 1 {
					item.Status = "failed"
					item.Error = "TIMEOUT"
					item.Facts = nil
				}
				results = append(results, item)
			}
			enc.Encode(reply)
		case "/internal/v1/scheduler/results:pull":
			enc.Encode(sc.ResultPage{Items: append([]sc.ResultItem{}, results...)})
		case "/internal/v1/scheduler/results:ack":
			var body struct {
				IDs []string `json:"task_ids"`
			}
			json.NewDecoder(r.Body).Decode(&body)
			var reply []sc.ItemReply
			for _, id := range body.IDs {
				status := "already_acked"
				for i, v := range results {
					if v.ID == id {
						results = append(results[:i], results[i+1:]...)
						status = "acked"
						break
					}
				}
				reply = append(reply, sc.ItemReply{ID: id, Status: status})
			}
			if ackLost {
				ackLost = false
				http.Error(w, "lost", 503)
				return
			}
			enc.Encode(map[string]any{"items": reply})
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	c, err := sc.NewClient(server.URL, "site-token-12345678", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	p := coreclient.Planner{Site: c, Store: s, Policy: d.RevisitPolicy{Retry: time.Hour}, Limit: 100, Now: func() time.Time { return now }}
	if ok, err := p.Scan(ctx); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, err := p.Collect(ctx); err == nil {
		t.Fatal("lost ACK not detected")
	}
	check := func(want string) {
		t.Helper()
		var got string
		if err := s.DB.QueryRow(`SELECT coalesce(string_agg(project_id||':'||phase||':'||coalesce(interval_level,0),',' ORDER BY project_id),'') FROM discovery.project_state`).Scan(&got); err != nil || got != want {
			t.Fatal(got, err, want)
		}
	}
	check("1:ack_pending:0,3:ack_pending:1")
	if _, err := p.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	check("1:retry:0,3:waiting:1")
	if err := s.ScheduleRescans(ctx, now, 24*time.Hour); err != nil {
		t.Fatal(err)
	}
	for _, days := range []int{1, 3} {
		now = now.Add(time.Duration(days) * 24 * time.Hour)
		if ok, err := p.SubmitDue(ctx, "refresh"); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if ok, err := p.Collect(ctx); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if days == 1 {
			check("1:retry:0,3:waiting:2")
		}
	}
	check("1:retry:0")
}

func TestPlannerBackfill(t *testing.T) {
	s, _, _ := setup(t, 10)
	ctx := t.Context()
	bounds := d.IDRange{Low: 1, High: 10}
	if err := s.RegisterScanRanges(ctx, bounds); err == nil {
		t.Fatal("accepted legacy ranges")
	}
	_, err := s.DB.Exec(`UPDATE discovery.scan_ranges SET next_id=4;
 INSERT INTO discovery.targets(project_id,task_type,item_key,status,heat,next_check_at) VALUES(8,'scratch.project.metadata.v1','','active',3,now())`)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("../../../scripts/backfill-discovery-checkpoints.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, dry := range []bool{true, false} {
		tx, err := s.DB.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.Exec(string(raw)); err != nil {
			t.Fatal(err)
		}
		var ranges, plans int
		if err := tx.QueryRow(`SELECT count(*),(SELECT count(*) FROM discovery.project_state WHERE interval_level=3) FROM discovery.scan_ranges WHERE checkpoint_ready AND next_id=4`).Scan(&ranges, &plans); err != nil || ranges != 2 || plans != 1 {
			t.Fatal(ranges, plans, err)
		}
		if dry {
			err = tx.Rollback()
		} else {
			err = tx.Commit()
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RegisterRange(ctx, bounds); err == nil {
		t.Fatal("legacy entry allowed")
	}
	bounds.High = 1000011
	if err := s.RegisterScanRanges(ctx, bounds); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := s.DB.QueryRow("SELECT count(*) FROM discovery.scan_ranges WHERE checkpoint_ready").Scan(&count); err != nil || count != 4 {
		t.Fatal(count, err)
	}
}

func TestPlannerEarlyResultAndDuplicate(t *testing.T) {
	s, _, _ := setup(t, 2)
	ctx := t.Context()
	w, _, err := s.FreezeScan(ctx, clock, 2, time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	v := d.Terminal{PlanItem: d.PlanItem{ID: 2, Key: w.Key(2), Mode: "discovery"}, Task: "a", Outcome: "saved", Finished: clock, Observed: clock}
	apply := func(want int) {
		t.Helper()
		ids, err := s.ApplyTerminals(ctx, []d.Terminal{v}, d.RevisitPolicy{}, clock)
		if err != nil || len(ids) != want {
			t.Fatal(ids, err)
		}
	}
	apply(0)
	if err := s.CommitScan(ctx, *w, scanResponse(w, 2), clock); err != nil {
		t.Fatal(err)
	}
	apply(1)
	apply(1)
	if err := s.FinishAcks(ctx, []string{"a"}); err != nil {
		t.Fatal(err)
	}
	apply(0)
	v.ID = 1
	v.Key = w.Key(1)
	v.Task = "b"
	v.Outcome = "inaccessible"
	apply(1)
	apply(1)
	var count int
	if err := s.DB.QueryRow("SELECT count(*) FROM discovery.project_state").Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
}

func TestPlannerGroupBackpressure(t *testing.T) {
	s, _, _ := setup(t, 5)
	ctx := t.Context()
	pause := map[d.Group]time.Time{d.GroupDiscovery: clock.Add(time.Hour)}
	if _, ok, err := s.FreezeScan(ctx, clock, 5, time.Minute, pause); err != nil || ok {
		t.Fatal(ok, err)
	}
	if _, err := s.DB.Exec("UPDATE discovery.scan_ranges SET next_id=0,next_scan_at=$1", clock); err != nil {
		t.Fatal(err)
	}
	w, ok, err := s.FreezeScan(ctx, clock, 5, time.Minute, pause)
	if err != nil || !ok || w.Round != 2 {
		t.Fatal(w, ok, err)
	}
}
