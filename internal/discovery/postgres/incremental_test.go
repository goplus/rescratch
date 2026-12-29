package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestIncrementalParity(t *testing.T) {
	n := 64
	if raw := os.Getenv("DISCOVERY_PERF_ROWS"); raw != "" {
		var err error
		n, err = strconv.Atoi(raw)
		if err != nil || n < 40 {
			t.Fatal(raw)
		}
	}
	for _, g := range []d.Group{d.GroupArchive, d.GroupComments, d.GroupRepair, d.GroupDiscovery, d.GroupRefresh, d.GroupRescan} {
		t.Run(string(g), func(t *testing.T) { compareEstimates(t, n, g) })
	}
}

func compareEstimates(t *testing.T, n int, g d.Group) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	baseline := testpostgres.NewThrough(t, "../../../migrations", "043_discovery_estimate_samples.sql")
	now := time.Date(2026, 12, 26, 11, 0, 0, 0, time.UTC)
	rounds := 3
	if n == 10000 {
		rounds = 12
	}
	if n >= 1000000 {
		rounds = 2
	}
	exec := func(pool *sql.DB, q string, args ...any) {
		t.Helper()
		if _, err := pool.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, pool := range []*sql.DB{baseline, db} {
		task, _ := g.TaskType()
		if pool == baseline && g == d.GroupRepair {
			task = "scratch.asset.repair.v1"
		}
		// 每次推进一秒，旧样本退出窗口。新增样本随后因冲突撤销。
		exec(pool, `INSERT INTO discovery.submissions(work_key,task_id,spec,estimate,applied_at)
 SELECT i::text,i::text,jsonb_build_object('work_key',i::text,'submitter','scratch','task_type',$1::text,'group',$2::text,
 'payload',jsonb_build_object('project_ids',jsonb_build_array(1+i%10)),'expected_value',1,'eligible_at','2026-01-01',
 'estimated_usage','{"http_requests":1,"download_bytes":1,"upload_bytes":1,"worker_ms":1}'::jsonb),
 '{"inputs":{"Follow":{"Band":1}}}',now() FROM generate_series(1,$3::int) i`, task, g, n+rounds+200)
		expiring := 0
		if os.Getenv("DISCOVERY_PERF_BATCH") != "" && n > 200 {
			expiring = 150
		}
		exec(pool, `INSERT INTO discovery.usage_samples(task_id,group_name,execution_mode,objects,band,concurrency,occurred_at,applied_at,download_bytes,upload_bytes,worker_ms,duration_ms,succeeded)
 SELECT i::text,$1,'fetch',1,CASE WHEN $1 IN ('scratch-refresh','scratch-rescan') THEN 1 END,2,
 $2::timestamptz - CASE WHEN i<=$4::int THEN interval '30 days' - (i-1)*interval '1 second' WHEN i<=$4::int+$5::int THEN interval '30 days' - interval '30 minutes' ELSE interval '1 hour' END,$2,
 i*13%50003,i*17%20000,i*7%1000,i*3%800+1,true FROM generate_series(1,$3::int) i`, g, now, n, rounds, expiring)
		if task == d.TaskMetadata {
			if g != d.GroupDiscovery {
				exec(pool, `INSERT INTO discovery.inbox(event_id,task_id,task_status,result_ref,facts,processed_at,result_at)
 SELECT task_id,task_id,'succeeded','r','{"version":1,"follow":{"Positive":1,"Total":2}}',applied_at,occurred_at FROM discovery.usage_samples`)
			}
		} else {
			exec(pool, `INSERT INTO discovery.collection_facts(task_id,group_name,project_id,occurred_at,applied_at,incremental,page,page_added,reason,extension,round,succeeded)
 SELECT task_id,group_name,1,occurred_at,applied_at,false,
 CASE WHEN group_name='scratch-comments' THEN 1 ELSE 0 END,CASE WHEN group_name='scratch-comments' THEN 2 ELSE 0 END,
 CASE WHEN group_name='scratch-repair' THEN 'lost' END,
 CASE WHEN group_name='scratch-repair' THEN '.png' END,
 CASE WHEN group_name='scratch-repair' THEN 1 ELSE 0 END,true FROM discovery.usage_samples`)
		}
		exec(pool, "ANALYZE discovery.submissions; ANALYZE discovery.usage_samples; ANALYZE discovery.inbox; ANALYZE discovery.collection_facts")
	}
	old, fast := &Store{DB: baseline}, &Store{DB: db}
	start := time.Now()
	if err := fast.StartEstimates(ctx, now); err != nil {
		t.Fatal(err)
	}
	defer fast.Estimates.Close()
	t.Logf("n=%d build=%v", n, time.Since(start))
	run := func(s *Store) any {
		result, err := probe(ctx, s, g, now)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	t.Logf("heap=%d MiB GC=%d", mem.HeapAlloc>>20, mem.NumGC)
	// 两侧都先准备相同语句，避免重复解析测试夹具掩盖持久化和触发器开销。
	prepare := func(query string) map[*sql.DB]*sql.Stmt {
		stmts := map[*sql.DB]*sql.Stmt{}
		for _, pool := range []*sql.DB{db, baseline} {
			stmt, err := pool.PrepareContext(ctx, query)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { stmt.Close() })
			stmts[pool] = stmt
		}
		return stmts
	}
	apply := func(stmt *sql.Stmt, args ...any) {
		if _, err := stmt.ExecContext(ctx, args...); err != nil {
			t.Fatal(err)
		}
	}
	add := prepare(`WITH u AS (
 INSERT INTO discovery.usage_samples(task_id,group_name,execution_mode,objects,band,concurrency,occurred_at,applied_at,download_bytes,upload_bytes,worker_ms,duration_ms,succeeded)
 SELECT i::text,group_name,execution_mode,objects,band,concurrency,$2,$2,999,22,505,501,true FROM discovery.usage_samples CROSS JOIN generate_series($1::int+1,$1::int+$4::int) i WHERE task_id='2' RETURNING task_id
 ), f AS (INSERT INTO discovery.collection_facts(task_id,group_name,project_id,occurred_at,applied_at,incremental,page,page_added,reason,extension,round,succeeded)
 SELECT task_id_new,group_name,project_id,$2,$2,incremental,page,page_added,reason,extension,round,succeeded FROM discovery.collection_facts CROSS JOIN (SELECT task_id task_id_new FROM u) ids WHERE task_id='2')
 INSERT INTO discovery.inbox(event_id,task_id,task_status,result_ref,facts,processed_at,result_at)
 SELECT task_id,task_id,'succeeded','r',CASE WHEN $3 THEN '{"version":1,"follow":{"Positive":1,"Total":2}}'::jsonb ELSE '{"version":1}'::jsonb END, $2,$2 FROM u`)
	conflict := prepare(`UPDATE discovery.inbox SET facts=facts || '{"conflict":true}'::jsonb WHERE event_id=$1`)
	loads := []string{"stable", "changing"}
	if os.Getenv("DISCOVERY_PERF_BATCH") != "" {
		loads = append(loads, "batch")
	}
	for _, load := range loads {
		var oldTime, newTime, writes, oldWrites time.Duration
		var times []time.Duration
		iterations := rounds
		if load == "batch" {
			iterations = 1
		}
		for i := 1; i <= iterations; i++ {
			phases := []string{"stable"}
			if load == "changing" {
				phases = []string{"change", "conflict"}
			}
			if load == "batch" {
				phases = []string{"batch"}
			}
			for _, phase := range phases {
				key := strconv.Itoa(n + i)
				step := time.Duration(0)
				switch phase {
				case "batch":
					step = time.Hour
				case "change":
					step = time.Second
				}
				now = now.Add(step)
				write := func(pool *sql.DB) time.Duration {
					started := time.Now()
					switch phase {
					case "batch", "change":
						count, offset := 1, n+i-1

						if phase == "batch" {
							count, offset = 200, n+rounds
						}

						apply(add[pool], offset, now.Add(-time.Microsecond), g == d.GroupRefresh || g == d.GroupRescan, count)
					case "conflict":
						apply(conflict[pool], key)
					}
					if phase == "stable" {
						return 0
					}
					return time.Since(started)
				}
				oldWrites += write(baseline)
				writes += write(db)
				requests := 1
				if phase == "batch" {
					requests = 64
				}
				for range requests {
					start = time.Now()
					got := run(fast)
					elapsed := time.Since(start)
					if fast.Estimates.x == nil || !fast.Estimates.x.asOf.Equal(now) {
						t.Fatal("unexpected fallback")
					}
					start = time.Now()
					want := run(old)
					base := time.Since(start)
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("%s got %+v want %+v", phase, got, want)
					}
					oldTime += base
					newTime += elapsed
					times = append(times, elapsed)
				}
			}
		}
		var backlog int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM discovery.estimate_changes").Scan(&backlog); err != nil || backlog != 0 {
			t.Fatal(backlog, err)
		}
		slices.Sort(times)
		t.Logf("%s queries=%d old=%v new=%v oldWrites=%v writes=%v ratio=%.1f totalRatio=%.1f p95=%v p99=%v", load, len(times), oldTime, newTime, oldWrites, writes, float64(oldTime)/float64(newTime), float64(oldTime+oldWrites)/float64(newTime+writes), times[(95*len(times)-1)/100], times[(99*len(times)-1)/100])
	}
}

func probe(ctx context.Context, s *Store, g d.Group, now time.Time) (any, error) {
	task, _ := g.TaskType()
	defaults := d.UsageDefault{TaskType: task, BaseObjects: 1, Version: "test", Usage: d.Usage{HTTPRequests: new(d.RequestCount(10)), DownloadBytes: new(d.ByteCount(1)), UploadBytes: new(d.ByteCount(1)), WorkerMS: new(d.Milliseconds(1))}}
	if task == d.TaskMetadata {
		c := d.Candidate{Bounds: &d.IDRange{Low: 1, High: 1}}
		if g != d.GroupDiscovery {
			c = d.Candidate{IDs: []d.ProjectID{1}, Band: 1, Previous: &now}
			if g == d.GroupRefresh {
				c.Target = &d.TargetGeneration{}
			}
		}
		in, err := s.EstimateInput(ctx, c, now)
		if err != nil {
			return nil, err
		}
		in.Concurrency = 2
		return d.EstimateScan(in, defaults)
	}
	in := d.CollectionInputs{}
	switch g {
	case d.GroupComments:
		in.Page = 1
	case d.GroupRepair:
		in.Reason = d.RepairLost
		in.Round = 1
		in.Extension = ".png"
	}
	if _, err := s.collectionInput(ctx, g, 1, now, &in); err != nil {
		return nil, err
	}
	if err := in.Resources(g, now, defaults); err != nil {
		return nil, fmt.Errorf("resources: %w", err)
	}
	in.Expected(g, d.CollectionDefaults{})
	in.History = nil
	in.Samples = nil
	return in, nil
}
