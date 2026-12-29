package postgres

import (
	"sync"
	"testing"
	"time"

	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestRanksStrictTiesAndDayBoundary(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	db.SetMaxOpenConns(1)
	store := Store{DB: db}
	day := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	_, err := db.Exec(`INSERT INTO discovery.inbox(event_id,task_id,task_status,facts,processed_at)
 SELECT i::text,i::text,'failed',jsonb_build_object('version',1,'heat',jsonb_build_object(i::text,
 jsonb_build_object('Samples',jsonb_build_array(jsonb_build_object('observedAt',$1::timestamptz)),
 'Growth',jsonb_build_array(CASE WHEN i<=20 THEN 1 ELSE 2 END,null,null)))),$1
 FROM generate_series(1,100)i`, day.Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	keys := []threshold{{0, 1}, {0, 2}, {0, 3}, {1, 2}}
	for _, offset := range []int{0, 0, 31} {
		ref, err := store.reference(t.Context(), day.AddDate(0, 0, offset), keys)
		if err != nil {
			t.Fatal(err)
		}
		for i, k := range keys {
			expected := []rank{{0, 100}, {20, 100}, {100, 100}, {}}[i]
			if offset == 31 {
				expected = rank{}
			}
			if got, ok := ref[k]; !ok || got != expected {
				t.Fatalf("day %d key %v got %v want %v", offset, k, got, expected)
			}
		}
	}
}

func TestRanksSharedAcrossConnections(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(0)
	day := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	if _, err := db.Exec(`CREATE SEQUENCE rank_builds;
 CREATE FUNCTION count_rank_build() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM nextval('rank_builds'); RETURN NULL; END $$;
 CREATE TRIGGER built AFTER INSERT ON discovery.heat_ranks FOR EACH STATEMENT EXECUTE FUNCTION count_rank_build()`); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			store := Store{DB: db}
			ref, err := store.reference(t.Context(), day, []threshold{{0, 1}})
			if err != nil || len(ref) != 1 {
				t.Error(ref, err)
			}
		})
	}
	wg.Wait()
	var n int
	if err := db.QueryRow("SELECT last_value FROM rank_builds").Scan(&n); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	t.Logf("8 个并发连接，同日排名构建 %d 次，耗时 %v", n, time.Since(start))
}

func TestRanksPruneAndReplay(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	s := Store{DB: db}
	day := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	if _, err := db.Exec(`INSERT INTO discovery.heat_ranks SELECT $1,0,i,i-1,1200 FROM generate_series(1,1200) i
 UNION ALL SELECT $1::timestamptz,0,'Infinity'::float8,1200,1200`, day); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("SELECT pg_advisory_xact_lock_shared(139004,$1::int)", day.Unix()/86400); err != nil {
		t.Fatal(err)
	}
	before := day.Add(time.Hour)
	if more, err := s.PruneTimings(t.Context(), before); err != nil || more {
		t.Fatal(more, err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if more, err := s.PruneTimings(t.Context(), before); err != nil || !more {
		t.Fatal(more, err)
	}
	var count int
	if err = db.QueryRow("SELECT count(*) FROM discovery.heat_ranks WHERE cutoff=$1", day).Scan(&count); err != nil || count != 201 {
		t.Fatal(count, err)
	}
	key := threshold{0, 1100}
	r, err := s.reference(t.Context(), day, []threshold{key})
	if err != nil || len(r) != 1 || r[key] != (rank{}) {
		t.Fatal(r, err)
	}
}
