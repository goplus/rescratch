package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	pg "github.com/goplus/rescratch/internal/discovery/postgres"
)

type gapClient struct {
	*fakeCore
	calls map[d.TaskID]int
	fail  d.TaskID
}

func (c *gapClient) GetTask(ctx context.Context, id d.TaskID) (d.TaskSnapshot, error) {
	c.calls[id]++
	if c.fail == id {
		return d.TaskSnapshot{}, errLookup
	}
	return c.fakeCore.GetTask(ctx, id)
}
func (c *gapClient) WatchEvents(_ context.Context, cur d.EventCursor) (d.EventPage, error) {
	return d.EventPage{NextCursor: cur.NextCursor}, nil
}

func TestReplayOnlyChecksRemainingGaps(t *testing.T) {
	s, core, e := setup(t, 4)
	e.Settings.BatchSize = 1
	for range 4 {
		steps(t, e, clock)
	}
	ctx := t.Context()
	client := &gapClient{fakeCore: core, calls: map[d.TaskID]int{}, fail: "index:v1:2-2:1"}
	e.Core = client
	put := func(page d.EventPage) {
		c, err := s.Cursor(ctx, e.Subscription)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Receive(ctx, c, page, clock); err != nil {
			t.Fatal(err)
		}
	}
	put(d.EventPage{CursorReset: true, Full: true, Active: []d.TaskID{"index:v1:4-4:1"}})
	complete(core, "index:v1:1-1:1", []d.MetadataResult{saved(1, clock)})
	// 重放仍有下一页时不可提前逐单查询。
	pending, err := s.Cursor(ctx, e.Subscription)
	if err != nil || !pending.Replaying {
		t.Fatal(pending, err)
	}
	put(d.EventPage{Active: []d.TaskID{"index:v1:3-3:1"}})
	if _, err = e.ReceiveAndApply(ctx, clock); !errors.Is(err, errLookup) {
		t.Fatal(err)
	}
	if len(client.calls) != 2 || client.calls[client.fail] != 1 || client.calls["index:v1:1-1:1"] != 1 {
		t.Fatal(client.calls)
	}
	// 模拟重启，成功页和失败项的冷却必须保留。
	e.Store = &pg.Store{DB: s.DB}
	if _, err = e.ReceiveAndApply(ctx, clock.Add(time.Second)); err != nil || client.calls[client.fail] != 1 {
		t.Fatal(client.calls, err)
	}
	client.fail = ""
	if _, err = e.ReceiveAndApply(ctx, clock.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	c, err := s.Cursor(ctx, e.Subscription)
	if err != nil || c.RepairRevision != nil || len(client.calls) != 2 || client.calls["index:v1:2-2:1"] != 2 || client.calls["index:v1:1-1:1"] != 1 {
		t.Fatal(c, client.calls, err)
	}
}

func TestInvalidEventOnlyChecksItsTask(t *testing.T) {
	s, core, e := setup(t, 2)
	e.Settings.BatchSize = 1
	steps(t, e, clock)
	steps(t, e, clock)
	ctx := t.Context()
	c, err := s.Cursor(ctx, e.Subscription)
	if err != nil {
		t.Fatal(err)
	}
	complete(core, "index:v1:2-2:1", []d.MetadataResult{saved(2, clock)})
	bad := core.events[0]
	bad.Facts.Version = 9
	if err = s.Receive(ctx, c, d.EventPage{Events: []d.InboxEvent{bad}}, clock); !errors.Is(err, d.ErrInvalidEvent) {
		t.Fatal(err)
	}
	client := &gapClient{fakeCore: core, calls: map[d.TaskID]int{}}
	e.Core = client
	if _, err = e.ReceiveAndApply(ctx, clock); err != nil || len(client.calls) != 1 || client.calls[bad.TaskID] != 1 {
		t.Fatal(client.calls, err)
	}
}

func TestDeferredPrefixDoesNotStarveOtherTargets(t *testing.T) {
	s, core, e := setup(t, 2)
	e.Settings.BatchSize = 1
	steps(t, e, clock)
	steps(t, e, clock)
	ctx := t.Context()
	complete(core, "index:v1:2-2:1", nil)
	bad := core.events[0]
	for i := range 1001 {
		alias := bad
		alias.ID = d.EventID(fmt.Sprint(i))
		core.events = append(core.events, alias)
	}
	if _, err := e.ReceiveAndApply(ctx, clock); err == nil {
		t.Fatal("expected incomplete result")
	}
	core.events = nil
	complete(core, "index:v1:1-1:1", []d.MetadataResult{saved(1, clock)})
	e.Store = &pg.Store{DB: s.DB}
	if progress, err := e.ReceiveAndApply(ctx, clock.Add(time.Millisecond)); err != nil || !progress {
		t.Fatal(progress, err)
	}
	var applied, dead, attempts int
	if err := s.DB.QueryRow("SELECT count(processed_at),count(dead_lettered_at),sum(apply_failures) FROM discovery.inbox").Scan(&applied, &dead, &attempts); err != nil || applied != 1 || dead != 0 || attempts != 0 {
		t.Fatal(applied, dead, attempts, err)
	}
	for i := range 10 {
		if err := s.MarkApplyFailure(ctx, bad.ID, d.ErrConflict, clock.Add(time.Duration(i)*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.DB.QueryRow("SELECT count(dead_lettered_at) FROM discovery.inbox").Scan(&dead); err != nil || dead != 1 {
		t.Fatal(dead, err)
	}
}

func TestLateArchiveRechecksSharedRepair(t *testing.T) {
	for _, resolved := range []bool{true, false} {
		t.Run(fmt.Sprint(resolved), func(t *testing.T) {
			s, e, now := archiveChecks(t, 2)
			client := collectionClient{Store: s}
			e.Core = client
			e.Results = client
			e.Settings.Collection.Repair = map[d.RepairReason]float64{d.RepairLost: .8}
			s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) { return nil, nil }
			ctx := t.Context()
			steps(t, e, now)
			steps(t, e, now)
			var older, late d.TaskID
			for id, dst := range map[int]*d.TaskID{1: &older, 2: &late} {
				if err := s.DB.QueryRow("SELECT task_id FROM discovery.submissions JOIN discovery.targets USING(target_id) WHERE project_id=$1", id).Scan(dst); err != nil {
					t.Fatal(err)
				}
			}
			deliver := func(id d.TaskID, at time.Time) {
				snapshot, err := client.GetTask(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				if err = s.Recover(ctx, *snapshot.Terminal, at); err != nil {
					t.Fatal(err)
				}
			}
			deliver(older, now)
			steps(t, e, now.Add(time.Second))
			steps(t, e, now.Add(2*time.Second))
			var repair d.TaskID
			if err := s.DB.QueryRow("SELECT task_id FROM discovery.submissions WHERE spec->>'group'=$1", d.GroupRepair).Scan(&repair); err != nil {
				t.Fatal(err)
			}
			var sawLate bool
			s.VerifyReferences = func(ctx context.Context, refs []pg.AssetReference, asset d.AssetMD5Ext, receipt d.ReceiptRef) (map[pg.AssetReference]bool, error) {
				if asset != fixtureAsset || string(receipt) != string(repair) || len(refs) != 1 {
					return nil, fmt.Errorf("unexpected verification")
				}
				if refs[0].Project == 2 {
					sawLate = true
				}
				return map[pg.AssetReference]bool{refs[0]: refs[0].Project == 1 || resolved}, nil
			}
			deliver(repair, now.Add(3*time.Second))
			if _, err := e.ReceiveAndApply(ctx, now.Add(3*time.Second)); err != nil {
				t.Fatal(err)
			}
			deliver(late, now.Add(4*time.Second))
			if _, err := e.ReceiveAndApply(ctx, now.Add(4*time.Second)); err != nil {
				t.Fatal(err)
			}
			var done bool
			if err := s.DB.QueryRow("SELECT status='done' FROM discovery.targets WHERE project_id=2 AND item_key LIKE 'sha256:%'").Scan(&done); err != nil || !sawLate || done != resolved {
				t.Fatal(done, sawLate, err)
			}
			var n int
			if err := s.DB.QueryRow("SELECT count(*) FROM discovery.targets WHERE project_id=2 AND task_type=$1 AND status<>'done'", d.TaskRepair).Scan(&n); err != nil || (n == 0) != resolved {
				t.Fatal(n, err)
			}
		})
	}
}
