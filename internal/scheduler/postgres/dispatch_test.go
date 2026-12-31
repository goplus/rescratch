package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

const kind = "scratch.project.metadata.v1"

func fixture(t testing.TB) (*Core, api.Site) {
	t.Helper()
	t.Skip("旧调度预留测试已由 scheduler.tasks 紧凑库测试替代")
	db, cfg := seeded(t)
	profile := cfg.TaskTypes[kind]
	p := scheduler.Policy{
		Capacities: map[string]scheduler.Estimate{
			"scratch-discovery": {DurationMS: 10000},
			"scratch-refresh":   {DurationMS: 10000},
		},
		Types: map[string]scheduler.TypePolicy{kind: {
			ResourcePoolIDs: profile.ResourcePoolIDs,
			Defaults: scheduler.Estimate{
				DurationMS: *profile.DefaultDurationMS,
				Usage:      profile.DefaultUsage,
			},
		}},
		LeaseTTL: time.Minute,
	}
	c, err := NewCore(db, p)
	if err != nil {
		t.Fatal(err)
	}
	client, err := c.Site("site", "updates")
	if err != nil {
		t.Fatal(err)
	}
	return c, client
}

func specFor(id string) api.TaskSpec {
	return api.TaskSpec{
		Submitter:      "site",
		WorkKey:        id,
		TaskType:       kind,
		Group:          "scratch-discovery",
		Payload:        json.RawMessage(`{"id":9007199254740993}`),
		ExpectedValue:  10,
		EstimatedUsage: api.ResourceVector{api.HTTPRequests: 7},
		EligibleAt:     time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

func submit(t *testing.T, s api.Site, id string) api.TaskRef {
	t.Helper()
	ref, err := s.SubmitTask(t.Context(), specFor(id))
	if err != nil || ref.TaskID == "" || ref.Reused {
		t.Fatal(ref, err)
	}
	return ref
}

func dbNow(t testing.TB, c *Core) time.Time {
	t.Helper()
	var now time.Time
	if err := c.db.QueryRowContext(t.Context(), "SELECT clock_timestamp()").Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now.UTC()
}

// 测试中通过真实预留和领取事务构造已领取的尝试。
func (c *Core) claimOne(ctx context.Context) (*scheduler.Delivery, error) {
	ds, err := c.reserveBatch(ctx, ReserveOptions{Limit: 1})
	if len(ds) == 0 {
		return nil, err
	}
	d := ds[0]
	if err != nil {
		return d, err
	}
	if err = c.enqueueReady(ds); err != nil {
		return nil, err
	}
	id := api.PullIdentity{ExecutorID: "node", SessionID: "session"}
	if _, err = c.Pull(ctx, id, api.PullRequest{MaxItems: 1}, d.Dispatch.DispatchID); err != nil {
		return nil, err
	}
	return c.Lookup(ctx, d.Dispatch.DispatchID)
}

func checkHolds(t *testing.T, db *sql.DB, count int) {
	t.Helper()
	var tasks, n, slots, requests, concurrency, rps int
	err := db.QueryRowContext(t.Context(), `SELECT
 (SELECT count(*) FROM scheduler.tasks WHERE status IN ('ready','leased')),
 (SELECT count(*) FROM scheduler.task_attempts WHERE settled_at IS NULL),
 (SELECT sum(fairness_reserved_usage) FROM scheduler.scheduling_groups),
 (SELECT reserved FROM scheduler.resource_pools WHERE id='scratch-daily'),
 (SELECT reserved FROM scheduler.resource_pools WHERE id='scratch-projects'),
 (SELECT reserved FROM scheduler.resource_pools WHERE id='scratch-rps')`).Scan(&tasks, &n, &slots, &requests, &concurrency, &rps)
	if err != nil || tasks != count || n != count || slots != 500*count || requests != 7*count || concurrency != count || rps != 0 {
		t.Fatalf("wanted %d held, tasks=%d attempts=%d slot_ms=%d requests=%d shared=%d rps=%d err=%v", count, tasks, n, slots, requests, concurrency, rps, err)
	}
}

func TestCompetingCores(t *testing.T) {
	for _, jobs := range []int{1, 2} {
		t.Run(fmt.Sprintf("tasks=%d", jobs), func(t *testing.T) {
			c, client := fixture(t)
			for i := range jobs {
				submit(t, client, fmt.Sprint(i))
			}
			const clients = 6
			results := make([]*scheduler.Delivery, clients)
			errs := make([]error, clients)
			var wg sync.WaitGroup
			start := make(chan struct{})
			for i := range clients {
				core, err := NewCore(c.db, c.policy)
				if err != nil {
					t.Fatal(err)
				}
				wg.Go(func() {
					<-start
					results[i], errs[i] = core.claimOne(t.Context())
				})
			}
			close(start)
			wg.Wait()
			count := 0
			for i, v := range results {
				if errs[i] != nil {
					t.Fatal(i, errs[i])
				}
				if v != nil {
					count++
				}
			}
			if count != jobs {
				t.Fatal(count)
			}
			checkHolds(t, c.db, jobs)
		})
	}
}

func verifyEvents(t *testing.T, s api.Site, want ...string) {
	t.Helper()
	var kinds []string
	c := api.EventCursor{SubscriptionID: "updates", Limit: 2}
	for range len(want) + 1 {
		page, err := s.WatchEvents(t.Context(), c)
		if err != nil {
			t.Fatal(err)
		}
		again, err := s.WatchEvents(t.Context(), c)
		if err != nil || !reflect.DeepEqual(again, page) {
			t.Fatal(again, page, err)
		}
		if len(page.Events) == 0 {
			if c.Cursor != page.NextCursor {
				t.Fatal(c, page)
			}
			break
		}
		for _, e := range page.Events {
			if e.TaskID == "" || e.EventID == "" || e.TaskStatus == "" || e.OccurredAt.IsZero() {
				t.Fatal(e)
			}
			kinds = append(kinds, e.EventType)
		}
		c.Cursor = page.NextCursor
	}
	if !slices.Equal(kinds, want) {
		t.Fatal(kinds, want)
	}
}

func TestCreditAndWindowReservation(t *testing.T) {
	c, site := fixture(t)
	ctx := t.Context()
	submit(t, site, "regular")
	urgent := specFor("urgent")
	urgent.Group = "scratch-refresh"
	urgent.DueAt = new(dbNow(t, c).Add(30 * time.Second))
	ref, err := site.SubmitTask(ctx, urgent)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.db.ExecContext(ctx, `UPDATE scheduler.scheduler_state SET urgent_slack_ms=60000;
  UPDATE scheduler.scheduling_groups SET fairness_settled_usage=5000 WHERE id='scratch-refresh';
  UPDATE scheduler.resource_pools SET capacity=7 WHERE id='scratch-daily'`); err != nil {
		t.Fatal(err)
	}
	v, err := c.claimOne(ctx)
	if err != nil || v == nil || v.Dispatch.TaskID != ref.TaskID {
		t.Fatal(v, err)
	}
	var ok bool
	err = c.db.QueryRowContext(ctx, `SELECT normal_dispatch_count=0 AND emergency_credit=0
 AND (SELECT fairness_reserved_usage=500 FROM scheduler.scheduling_groups WHERE id='scratch-refresh')
 FROM scheduler.scheduler_state`).Scan(&ok)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if next, err := c.claimOne(ctx); err != nil || next != nil {
		t.Fatal(next, err)
	}
	if err = c.Report(ctx, reportFor(v, "succeeded", 1, 7, 500)); err != nil {
		t.Fatal(err)
	}
	if _, err = c.db.ExecContext(ctx, `UPDATE scheduler.resource_pools SET consumed=capacity,window_started_at=now()-interval '2 days',
  window_ends_at=now()-interval '1 day' WHERE id='scratch-daily'`); err != nil {
		t.Fatal(err)
	}
	next, err := c.claimOne(ctx)
	if err != nil || next == nil || next.Dispatch.TaskID == ref.TaskID {
		t.Fatal(next, err)
	}
	checkHolds(t, c.db, 1)
}

func TestInvalidPolicy(t *testing.T) {
	c, _ := fixture(t)
	if _, err := NewCore(nil, c.policy); err == nil {
		t.Fatal("accepted nil db")
	}
	if _, err := NewCore(c.db, scheduler.Policy{}); err == nil {
		t.Fatal("accepted empty policy")
	}
	c.policy.Types[kind] = scheduler.TypePolicy{ResourcePoolIDs: []string{"x", "x"}}
	if _, err := NewCore(c.db, c.policy); err == nil {
		t.Fatal("accepted duplicate pool binding")
	}
}
