package catalog

import (
	"testing"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/testpostgres"
)

// A successful metadata fetch keeps the project active even when the source fetch fails.
func publishProjectObservation(t *testing.T, service *Service, at time.Time, metadata *archiveapi.Metadata) {
	t.Helper()
	p := archiveapi.Publication{RepoID: RepoID(sampleProject), ObservedAt: at, Result: "gone", Status: "inaccessible"}
	if metadata != nil {
		p.Metadata = metadata
		p.Result = "error"
		p.Status = "failed"
		p.ErrorCode = "PROJECT_FILE_UNAVAILABLE"
	}
	key := at.Format(time.RFC3339) + "/" + string(p.Result)
	if _, _, err := service.Publish(t.Context(), "sync", key, sampleProject, p); err != nil {
		t.Fatalf("publish observation at %v: %v", at, err)
	}
}

func TestLateObservationSplitsCurrentStatusInterval(t *testing.T) {
	db := testpostgres.New(t, "../../../../migrations")
	service := New(db, nil)
	metadata := &archiveapi.Metadata{ID: sampleProject, Public: new(true)}
	jan2 := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	jan3, jan4 := jan2.AddDate(0, 0, 1), jan2.AddDate(0, 0, 2)
	publishProjectObservation(t, service, jan2, metadata)
	publishProjectObservation(t, service, jan4, metadata)
	publishProjectObservation(t, service, jan3, nil)

	checkActiveSince := func(want time.Time) {
		t.Helper()
		var status string
		var since time.Time
		if err := db.QueryRow(`SELECT status, status_since FROM mirror.projects WHERE project_id=$1`, sampleProject).Scan(&status, &since); err != nil {
			t.Fatal(err)
		}
		if status != "active" || !since.Equal(want) {
			t.Fatalf("got %s since %v, want active since %v", status, since, want)
		}
	}
	checkActiveSince(jan4)
	// At the same timestamp the second observation follows the first one.
	publishProjectObservation(t, service, jan3, metadata)
	checkActiveSince(jan3)
	publishProjectObservation(t, service, jan2.Add(12*time.Hour), metadata)
	checkActiveSince(jan3)
}

func TestProjectFirstSeenRequiresMetadata(t *testing.T) {
	db := testpostgres.New(t, "../../../../migrations")
	service := New(db, nil)
	metadata := &archiveapi.Metadata{ID: sampleProject, Public: new(true)}
	jan2 := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	jan1 := jan2.AddDate(0, 0, -1)
	publishProjectObservation(t, service, jan2, metadata)
	publishProjectObservation(t, service, jan1, nil)

	checkFirstSeen := func(want time.Time) {
		t.Helper()
		var got time.Time
		if err := db.QueryRow(`SELECT first_seen_at FROM mirror.projects WHERE project_id=$1`, sampleProject).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if !got.Equal(want) {
			t.Fatalf("first_seen_at = %v, want %v", got, want)
		}
	}
	checkFirstSeen(jan2)
	earlierMetadata := jan1.Add(12 * time.Hour)
	publishProjectObservation(t, service, earlierMetadata, metadata)
	checkFirstSeen(earlierMetadata)
}

func TestLateMetadataKeepsLegacyTitle(t *testing.T) {
	db := testpostgres.New(t, "../../../../migrations")
	service := New(db, nil)
	jan2 := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	meta := &archiveapi.Metadata{ID: sampleProject, Public: new(true), Title: new("new-title")}
	publishProjectObservation(t, service, jan2, meta)
	// Before the service split, attributes were kept only in attribute history.
	if _, err := db.Exec(`UPDATE mirror.observations SET attributes=NULL WHERE project_id=$1`, sampleProject); err != nil {
		t.Fatal(err)
	}
	meta.Title = new("old-title")
	publishProjectObservation(t, service, jan2.AddDate(0, 0, -1), meta)
	var title string
	if err := db.QueryRow(`SELECT title FROM mirror.projects WHERE project_id=$1`, sampleProject).Scan(&title); err != nil || title != "new-title" {
		t.Fatalf("title = %s, %v", title, err)
	}
}
