package postgres

import (
	"context"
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
	list := listVersions(func(ctx context.Context, id int64, marker string) (api.VersionPage, error) {
		if id != 7 {
			t.Fatal(id)
		}
		switch marker {
		case "":
			return api.VersionPage{Versions: []api.WorkVersion{{Version: strings.Repeat("a", 64)}}, Marker: "next"}, nil
		case "next":
			return api.VersionPage{Versions: []api.WorkVersion{{Version: strings.Repeat("b", 64)}}}, nil
		default:
			t.Fatal(marker)
			return api.VersionPage{}, nil
		}
	})
	if err := s.recount(ctx, list); err != nil {
		t.Fatal(err)
	}
	if err := s.recount(ctx, list); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	var count int
	if err := s.DB.QueryRow("SELECT version_count FROM archive.projects WHERE project_id=7").Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
}

type listVersions func(context.Context, int64, string) (api.VersionPage, error)

func (f listVersions) Versions(ctx context.Context, id int64, marker string) (api.VersionPage, error) {
	return f(ctx, id, marker)
}

func TestWorkRecountDuringPublication(t *testing.T) {
	ctx := t.Context()
	s := Works{DB: testpostgres.New(t, "../../../migrations")}
	if _, err := s.Ensure(ctx, 1); err != nil {
		t.Fatal(err)
	}
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	in := api.WorkCommit{SourceIntent: api.SourceIntent{Format: "scratch3_json", Version: a, Size: 42}}
	if _, err := s.Save(ctx, 1, in, map[string]string{}); err != nil {
		t.Fatal(err)
	}
	err := s.recount(ctx, listVersions(func(ctx context.Context, id int64, _ string) (api.VersionPage, error) {
		in.Version = b
		in.Revision++
		_, err := s.Save(ctx, id, in, map[string]string{})
		return api.VersionPage{Versions: []api.WorkVersion{{Version: a}}}, err
	}))
	if err != nil {
		t.Fatal(err)
	}
	outage := errors.New("listing failed")
	err = s.recount(ctx, listVersions(func(context.Context, int64, string) (api.VersionPage, error) { return api.VersionPage{}, outage }))
	if !errors.Is(err, outage) {
		t.Fatal("new publication lost pending recount", err)
	}
	var pending bool
	if err := s.DB.QueryRow("SELECT recount_at>now() AND version_count=1 FROM archive.projects WHERE project_id=1").Scan(&pending); err != nil || !pending {
		t.Fatal(pending, err)
	}
}
