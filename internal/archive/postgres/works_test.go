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
		go func() { _, err := s.Save(ctx, 1, in, map[string]string{name: "missing"}); results <- err }()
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
	if _, err = s.Save(ctx, 1, in, map[string]string{}); !errors.Is(err, sql.ErrNoRows) {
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
		saved, err := s.Save(ctx, 7, in, map[string]string{})
		if err != nil || saved.Version != in.Version || saved.Revision != int64(i+1) {
			t.Fatal(saved, err)
		}
	}
	if _, err := s.Save(ctx, 7, stale, map[string]string{}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	stale.Revision = 3
	stale.Modified = new(time.Date(2026, 1, 4, 0, 0, 0, 0, time.UTC))
	stale.Format = "sb2_zip"
	if _, err := s.Save(ctx, 7, stale, map[string]string{}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("historical format changed", err)
	}
	stale.Format = "scratch3_json"
	stale.Version = strings.Repeat("c", 64)
	stale.Revision = 1
	if _, err := s.Save(ctx, 7, stale, map[string]string{}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("stale source accepted", err)
	}
	page, err := s.Versions(ctx, 7, "")
	if err != nil || len(page.Versions) != 2 || page.Versions[0].Version != strings.Repeat("a", 64) {
		t.Fatal(page, err)
	}
	first, err := s.Version(ctx, 7, strings.Repeat("a", 64))
	if err != nil || !first.Uploaded.Equal(page.Versions[0].Uploaded) {
		t.Fatal(first, err)
	}
	var modified time.Time
	if err := s.DB.QueryRow("SELECT modified_at FROM archive.project_versions WHERE project_id=7 AND version=decode($1,'hex')", first.Version).Scan(&modified); err != nil || modified.Day() != 1 {
		t.Fatal(modified, err)
	}
	var count int
	if err := s.DB.QueryRow("SELECT version_count FROM archive.projects WHERE project_id=7").Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
}

func TestWorkVersionPages(t *testing.T) {
	s := Works{DB: testpostgres.New(t, "../../../migrations")}
	if _, err := s.DB.Exec(`INSERT INTO archive.projects(project_id) VALUES (1),(2);
 INSERT INTO archive.project_versions(project_id,version,format,archived_at)
 SELECT 1,decode(lpad(to_hex(i),64,'0'),'hex'),'scratch3_json',now() FROM generate_series(1,101) i`); err != nil {
		t.Fatal(err)
	}
	first, err := s.Versions(t.Context(), 1, "")
	if err != nil || len(first.Versions) != 100 || first.Marker != first.Versions[99].Version {
		t.Fatal(first.Marker, err)
	}
	last, err := s.Versions(t.Context(), 1, first.Marker)
	if err != nil || len(last.Versions) != 1 || last.Marker != "" || last.Versions[0].Version <= first.Marker {
		t.Fatal(last, err)
	}
	if _, err = s.Version(t.Context(), 2, first.Marker); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
}
