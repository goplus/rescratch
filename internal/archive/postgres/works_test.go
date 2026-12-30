package postgres

import (
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestWorkRevision(t *testing.T) {
	s := Works{DB: testpostgres.New(t, "../../../migrations")}
	ctx := t.Context()
	cur, err := s.Ensure(ctx, 1)
	if err != nil || cur.Status() != "EMPTY" {
		t.Fatal(cur, err)
	}
	at := time.Now().UTC()
	const name = "4e93aeb2c90fa41236c48d267cd5d4c5.svg"
	in := api.WorkCommit{Modified: &at, SourceIntent: api.SourceIntent{Format: "scratch3_json", Version: strings.Repeat("a", 64), Size: 99}, Assets: []string{name}}
	results := make(chan error, 2)
	for range 2 {
		go func() { _, err := s.Save(ctx, 1, in, map[string]string{name: "missing"}, 1); results <- err }()
	}
	first, second := <-results, <-results
	if !(first == nil && errors.Is(second, sql.ErrNoRows) || second == nil && errors.Is(first, sql.ErrNoRows)) {
		t.Fatal(first, second)
	}
	cur, err = s.Ensure(ctx, 1)
	if err != nil || cur.Status() != "PARTIAL" || cur.Revision != 1 {
		t.Fatal(cur, err)
	}
	cur, err = s.Repaired(ctx, 1, in.Version, name)
	if err != nil || cur.Status() != "COMPLETE" || cur.Revision != 2 {
		t.Fatal(cur, err)
	}
	in.Revision = cur.Revision
	earlier := at.Add(-time.Hour)
	in.Modified = &earlier
	if _, err = s.Save(ctx, 1, in, map[string]string{}, 1); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
}

func TestWorkRevertAndLateWrite(t *testing.T) {
	ctx := t.Context()
	s := Works{DB: testpostgres.New(t, "../../../migrations")}
	if _, err := s.Ensure(ctx, 7); err != nil {
		t.Fatal(err)
	}
	var stale api.WorkCommit
	for i, v := range []string{"a", "b", "a"} {
		at := time.Date(2026, 1, i+1, 0, 0, 0, 0, time.UTC)
		in := api.WorkCommit{Operation: at.String(), Revision: int64(i), Modified: &at, SourceIntent: api.SourceIntent{Format: "scratch3_json", Version: strings.Repeat(v, 64), Size: 20}}
		if i == 1 {
			stale = in
		}
		saved, err := s.Save(ctx, 7, in, map[string]string{}, int64(min(i+1, 2)))
		if err != nil || saved.Version != in.Version || saved.Revision != int64(i+1) {
			t.Fatal(saved, err)
		}
	}
	if _, err := s.Save(ctx, 7, stale, map[string]string{}, 2); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	var count int
	if err := s.DB.QueryRow("SELECT version_count FROM archive.projects WHERE project_id=7").Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
}
