package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	"github.com/goplus/rescratch/internal/testpostgres"
)

type testInventory struct {
	files []api.WorkVersion
	stuck bool
	fail  bool
}

func (i testInventory) Versions(_ context.Context, _ int64, marker string) (api.VersionPage, error) {
	if marker == "" || i.stuck {
		return api.VersionPage{Marker: "more"}, nil
	}
	return api.VersionPage{Versions: i.files}, nil
}
func (i testInventory) VerifySource(context.Context, int64, api.WorkVersion) error {
	if i.fail {
		return archive.ErrHashMismatch
	}
	return nil
}

func TestWorkBackfill(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := NewObjects(db, backend)
	defer objects.Close()
	s := NewWorkCatalog(db, objects)
	at := time.Now().UTC().Truncate(time.Microsecond)
	m := archive.Metadata{ID: 7, Public: new(true), Title: new("new"), Description: new("text"), Instructions: new("play")}
	m.Author.ID = new(int64(22))
	m.History.Created = &at
	if _, _, err := s.Publish(ctx, "sync", "demo", 7, archive.ProjectPublication{RepoID: "scratch-7", ObservedAt: at, Result: "metadata", Status: "metadata", Metadata: &m, Metrics: &archive.Metrics{Views: new(int64(24)), Loves: new(int64(0)), Favorites: new(int64(8)), Remixes: new(int64(4))}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE archive.projects SET status=NULL,views=NULL,remixes=NULL,loves=NULL,favorites=NULL,metrics_observed_at=NULL,last_observed_at=NULL,author_id=NULL,description=NULL,version=decode(repeat('a',64),'hex'),format='scratch3_json',archived_at=now(),version_count=1;
 UPDATE mirror.observations SET metrics='{}'`); err != nil {
		t.Fatal(err)
	}
	a := api.WorkVersion{Format: "scratch3_json", Version: strings.Repeat("a", 64), Size: 42, Uploaded: at}
	b := api.WorkVersion{Format: "sb2_zip", Version: strings.Repeat("b", 64), Size: 56, Uploaded: at.Add(-time.Hour)}
	inv := testInventory{files: []api.WorkVersion{a, b}}
	for _, bad := range []testInventory{{stuck: true}, {files: []api.WorkVersion{a, a}}, {files: []api.WorkVersion{b}}, {files: inv.files, fail: true}} {
		if err = s.Backfill(ctx, bad, 0, true); err == nil {
			t.Fatal("invalid inventory accepted")
		}
	}
	if err = s.Backfill(ctx, inv, 0, false); err != nil {
		t.Fatal(err)
	}
	var ok bool
	if err = db.QueryRow(`SELECT status IS NULL AND description IS NULL AND version_count=1 AND NOT EXISTS(SELECT FROM archive.project_versions) FROM archive.projects`).Scan(&ok); err != nil || !ok {
		t.Fatal(ok, err)
	}
	for range 2 {
		if err = s.Backfill(ctx, inv, 0, true); err != nil {
			t.Fatal(err)
		}
		if err = db.QueryRow(`SELECT status='active' AND views=24 AND remixes=4 AND loves=0 AND favorites=8 AND metrics_observed_at=first_seen_at AND last_observed_at=first_seen_at AND author_id=22 AND description='text' AND instructions='play' AND version_count=2 AND revision=1 AND
 (SELECT count(*) FROM archive.project_versions)=2 AND (SELECT metrics FROM mirror.observations)='{}' FROM archive.projects`).Scan(&ok); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	if _, err = db.Exec("UPDATE mirror.observations SET attributes='{}'"); err != nil {
		t.Fatal(err)
	}
	if err = s.Backfill(ctx, inv, 0, true); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if err = s.Backfill(ctx, inv, 7, true); err != nil {
		t.Fatal(err)
	}
}

func TestBackfillVisibilityWithoutSnapshot(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	_, err := db.Exec(`INSERT INTO archive.projects(project_id,status) VALUES(1,NULL),(2,NULL);
 INSERT INTO mirror.projects(project_id,status,first_seen_at,status_since,last_observed_at,author_user_id)
 VALUES(1,'gone',now(),now(),now(),22)`)
	if err != nil {
		t.Fatal(err)
	}
	s := NewWorkCatalog(db, nil)
	if err := s.Backfill(t.Context(), testInventory{}, 0, true); err != nil {
		t.Fatal(err)
	}
	var ok bool
	if err := db.QueryRow(`SELECT EXISTS(SELECT FROM archive.projects WHERE project_id=1 AND status='gone' AND author_id=22 AND last_observed_at IS NOT NULL)
 AND EXISTS(SELECT FROM archive.projects WHERE project_id=2 AND status='active' AND last_observed_at IS NULL)`).Scan(&ok); err != nil || !ok {
		t.Fatal(ok, err)
	}
}
