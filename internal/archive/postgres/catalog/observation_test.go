package catalog

import (
	"database/sql"
	"testing"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestObserveMissingAssets(t *testing.T) {
	db := testpostgres.New(t, "../../../../migrations")
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, "INSERT INTO mirror.projects(project_id,status_since,first_seen_at,last_observed_at) VALUES(42,now(),now(),now())"); err != nil {
		t.Fatal(err)
	}
	service := New(db, nil)
	var nilSlice []archiveapi.MissingAsset
	for _, tc := range []struct {
		name     string
		assets   *[]archiveapi.MissingAsset
		expected sql.NullString
	}{
		{"unrecorded", nil, sql.NullString{}},
		{"empty", &[]archiveapi.MissingAsset{}, sql.NullString{String: "[]", Valid: true}},
		{"present nil slice", &nilSlice, sql.NullString{String: "[]", Valid: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id, err := service.Observe(ctx, archive.Observation{ProjectID: 42, ObservedAt: time.Now(), Result: archivebase.ObservationResultError, MissingAssets: tc.assets})
			if err != nil {
				t.Fatal(err)
			}
			var got sql.NullString
			if err = db.QueryRowContext(ctx, "SELECT missing_assets::text FROM mirror.observations WHERE observation_id=$1", id).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != tc.expected {
				t.Fatalf("missing_assets = %#v, want %#v", got, tc.expected)
			}
		})
	}
}
