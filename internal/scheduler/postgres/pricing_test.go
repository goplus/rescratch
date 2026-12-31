package postgres

import (
	"context"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

func refreshForTest(t testing.TB, c *Core) error {
	tx, err := c.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return c.refresh(t.Context(), tx)
}

func seedPricing(t testing.TB, c *Core, n int) {
	t.Helper()
	if _, err := c.db.ExecContext(t.Context(), `INSERT INTO scheduler.tasks
 (submitter,work_key,task_type,input_digest,payload,group_id,expected_value,eligible_at,estimated_usage)
 SELECT 'site',i::text,$1,repeat('a',64),'{}','scratch-discovery',1,now(),'{"http_requests":7}'
 FROM generate_series(1,$2::int) AS i`, kind, n); err != nil {
		t.Fatal(err)
	}
	if err := refreshForTest(t, c); err != nil {
		t.Fatal(err)
	}
}

func TestRepriceBoundedAndContinuous(t *testing.T) {
	c, _ := fixture(t)
	seedPricing(t, c, repriceLimit+10)
	lane := c.pricing.kinds[kind]
	tail := lane.tasks.Back().Value.(*priceInput)
	if _, err := c.db.Exec(`INSERT INTO scheduler.estimator_states
 (scope_type,scope_id,metric,estimate,alpha,sample_count,model_version)
 VALUES ('task_type',$1,'http_requests',2,0.2,1,'v1')`, kind); err != nil {
		t.Fatal(err)
	}
	step := func() {
		t.Helper()
		c.nextForecast = time.Time{}
		if err := refreshForTest(t, c); err != nil {
			t.Fatal(err)
		}
	}
	step()
	count := 0
	for _, e := range c.pricing.byID {
		if e.Value.(*priceInput).version == 1 {
			count++
		}
	}
	if count != repriceLimit || tail.version != 0 {
		t.Fatal(count, tail.version)
	}
	batchSQL(t, c, "UPDATE scheduler.estimator_states SET estimate=3 WHERE scope_type='task_type'")
	step()
	if tail.version != 2 {
		t.Fatal("模型变化重置了扫描位置")
	}
	step()
	if lane.tasks.Front().Value.(*priceInput).version != 2 {
		t.Fatal("没有新事件时重估未推进")
	}
	d := reserveOne(t, c)
	if d.Dispatch.ReservedUsage[api.HTTPRequests] != 21 || c.pricing.byID[d.Dispatch.TaskID] != nil {
		t.Fatal(d)
	}
}

func TestRepriceRemovedAndExpired(t *testing.T) {
	c, site := fixture(t)
	spec := specFor("expired")
	spec.ExpiresAt = new(spec.EligibleAt.Add(time.Hour))
	if _, err := site.SubmitTask(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	if _, err := c.claimOne(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(c.pricing.byID) != 0 || len(c.pricing.kinds) != 0 {
		t.Fatal("过期任务仍占用估价缓存")
	}
}

func TestProgressSkipsGroupAndReserveSkipsExecutor(t *testing.T) {
	c, site := fixture(t)
	submit(t, site, "first")
	d := reserveOne(t, c)
	tx, err := c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("SELECT id FROM scheduler.scheduling_groups FOR NO KEY UPDATE"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err = c.Report(ctx, reportFor(d, "running", 1, 2, 3)); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	submit(t, site, "second")
	tx, err = c.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("SELECT id FROM scheduler.executors FOR NO KEY UPDATE"); err != nil {
		t.Fatal(err)
	}
	if next, err := c.claimOne(ctx); err != nil || next == nil {
		t.Fatal(next, err)
	}
}

func BenchmarkForecastRefresh(b *testing.B) {
	c, _ := fixture(b)
	seedPricing(b, c, 100000)
	if _, err := c.db.Exec(`INSERT INTO scheduler.estimator_states
 (scope_type,scope_id,metric,estimate,alpha,sample_count,model_version)
 VALUES ('task_type',$1,'http_requests',2,0.2,1,'v1')`, kind); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		if _, err := c.db.Exec("UPDATE scheduler.estimator_states SET estimate=5-estimate WHERE scope_type='task_type'"); err != nil {
			b.Fatal(err)
		}
		c.nextForecast = time.Time{}
		b.StartTimer()
		if err := refreshForTest(b, c); err != nil {
			b.Fatal(err)
		}
	}
}

// 选中仍在等待重估的任务时，必须按新预算复核，不能按旧排名直接扣款。
func TestRepriceStaleWinner(t *testing.T) {
	c, _ := fixture(t)
	seedPricing(t, c, repriceLimit+1)
	lane := c.pricing.kinds[kind]
	// 同组同时间同价值时，编号最小的任务优先，将它移到重估队尾。
	var first string
	for id := range c.pricing.byID {
		if first == "" || id < first {
			first = id
		}
	}
	lane.tasks.MoveToBack(c.pricing.byID[first])
	if _, err := c.db.Exec(`INSERT INTO scheduler.estimator_states
 (scope_type,scope_id,metric,estimate,alpha,sample_count,model_version)
 VALUES ('task_type',$1,'http_requests',2,0.2,1,'v1')`, kind); err != nil {
		t.Fatal(err)
	}
	batchSQL(t, c, "UPDATE scheduler.resource_pools SET capacity=7 WHERE id='scratch-daily'")
	c.nextForecast = time.Time{}
	if d, err := c.claimOne(t.Context()); err != nil || d != nil {
		t.Fatal(d, err)
	}
	checkHolds(t, c.db, 0)
	if c.pricing.byID[first].Value.(*priceInput).version != lane.version {
		t.Fatal("未复核过时的首选任务")
	}
}
