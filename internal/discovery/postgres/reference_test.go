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
