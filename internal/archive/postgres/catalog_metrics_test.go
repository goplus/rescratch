package postgres

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestReadMetricsStatusesAndCursor(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, `INSERT INTO mirror.projects(project_id,status_since,first_seen_at,last_observed_at,status)
VALUES (100,now(),now(),now(),'active'),(101,now(),now(),now(),'active'),(102,now(),now(),now(),'gone')`); err != nil {
		t.Fatal(err)
	}
	service := NewWorkCatalog(db, nil)
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	for i, at := range []time.Time{base, base.Add(time.Minute)} {
		metrics, _ := json.Marshal(map[string]int64{"views": int64(i + 1), "loves": 2, "favorites": 3})
		status := archivebase.ObservationCollectionMetadata
		if _, err := service.Observe(ctx, archive.Observation{ProjectID: 100, ObservedAt: at, Result: "metadata", CollectionStatus: &status, Attributes: json.RawMessage(`{"id":100,"public":true}`), Metrics: metrics}); err != nil {
			t.Fatal(err)
		}
	}
	in := archive.MetricsBatchReadRequest{ProjectIDs: []int64{100, 101, 102}, From: base.Add(-time.Minute), To: base.Add(time.Hour), Fields: []string{"views", "loves", "favorites"}, Limit: 1}
	first, err := service.ReadMetrics(ctx, in)
	if err != nil || first.NextCursor == nil || len(first.Items) != 1 || first.Items[0].ProjectID != 100 || len(first.Items[0].Samples) != 1 {
		t.Fatalf("first=%+v err=%v", first, err)
	}
	in.Cursor = first.NextCursor
	second, err := service.ReadMetrics(ctx, in)
	if err != nil || second.NextCursor != nil || len(second.Items) != 3 {
		t.Fatalf("second=%+v err=%v", second, err)
	}
	if second.Items[0].Status != "ok" || second.Items[1].Status != "no_samples" || second.Items[2].Status != "unavailable" {
		t.Fatalf("statuses=%+v", second.Items)
	}
	for _, bad := range []archive.MetricsBatchReadRequest{{ProjectIDs: []int64{100, 100}, From: in.From, To: in.To, Fields: in.Fields, Limit: 1}, {ProjectIDs: []int64{100}, From: in.To, To: in.From, Fields: in.Fields, Limit: 1}, {ProjectIDs: []int64{100}, From: in.From, To: in.To, Fields: []string{"views"}, Limit: 1}, {ProjectIDs: []int64{100}, From: in.From, To: in.To, Fields: in.Fields, Limit: 1, Cursor: new(string)}} {
		if _, err := service.ReadMetrics(ctx, bad); err == nil {
			t.Fatalf("accepted invalid request: %+v", bad)
		}
	}
}
