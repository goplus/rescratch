package web

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/goplus/rescratch/internal/web/query"
)

func TestArchiveEventsThroughWeb(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	reader, err := query.New(db)
	if err != nil {
		t.Fatal(err)
	}
	const token = "archive-events-test-admin"
	authorizer, err := NewTokenAuthorizer(token)
	if err != nil {
		t.Fatal(err)
	}
	ports := testPorts(reader, archiveapi.RepositoryClient{})
	ports.ArchiveEvents = reader
	h, err := NewHandler(ports, false, WithAdminAuthorizer(authorizer))
	if err != nil {
		t.Fatal(err)
	}
	const project int64 = 9007199254740993
	runID := uuid.New()
	// Historical event feeds read immutable receipts from before the cutover.
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	seed := func(id int64, key, version, status string, run *uuid.UUID) archive.PublicationReceipt {
		t.Helper()
		at = at.Add(time.Second)
		if _, err := db.Exec(`INSERT INTO mirror.projects(project_id,status_since,first_seen_at,last_observed_at) VALUES($1,now(),now(),now()) ON CONFLICT DO NOTHING`, id); err != nil {
			t.Fatal(err)
		}
		var obs int64
		if err := db.QueryRow(`INSERT INTO mirror.observations(project_id,observed_at,result) VALUES($1,$2,'error') RETURNING observation_id`, id, at).Scan(&obs); err != nil {
			t.Fatal(err)
		}
		v := fmt.Sprintf("%x", sha256.Sum256([]byte(version)))
		receipt := archive.PublicationReceipt{PublishedAt: at, ObservationID: &obs, VersionID: &v, CommitID: &key, Status: status}
		raw, _ := json.Marshal(receipt)
		if _, err := db.Exec(`INSERT INTO mirror.catalog_publication_operations(publisher_id,publication_id,project_id,request_sha256,source_run_id,observation_id,receipt_json,published_at) VALUES('sync',$1,$2,$3,$4,$5,$6,$7)`, key, id, v, run, obs, string(raw), at); err != nil {
			t.Fatal(err)
		}
		return receipt
	}
	original := seed(project, "a", "a", "partial", &runID)
	second := seed(project, "b", "b", "complete", nil)
	seed(project, "a-again", "a", "partial", nil)
	seed(project, "a-repaired", "a", "complete", nil)
	third := seed(42, "thumbnail", "c", "failed", nil)

	get := func(path, credential string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if credential != "" {
			req.Header.Set("Authorization", "Bearer "+credential)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	admin := "/api/v1/admin/archive-events"
	public := "/api/v1/archive-events"
	assertError(t, get(admin+"?kind=first_archive", ""), 401, "UNAUTHENTICATED")
	assertError(t, get(public, ""), 400, "INVALID_ARGUMENT")
	assertError(t, get(public+"?kind=first_archive&kind=new_version", ""), 400, "INVALID_ARGUMENT")
	assertError(t, get(public+"?kind=first_archive&from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z", ""), 400, "INVALID_ARGUMENT")
	for _, until := range []string{"2026-01-01T00:00:00Z", "2025-12-31T00:00:00Z"} {
		assertError(t, get(admin+"?kind=first_archive&from=2026-01-01T00:00:00Z&to="+until, token), 400, "INVALID_ARGUMENT")
	}

	load := func(path, credential string) api.ArchiveEventsPage[api.AdminArchiveEvent] {
		t.Helper()
		w := get(path, credential)
		var page api.ArchiveEventsPage[api.AdminArchiveEvent]
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil {
			t.Fatalf("GET %s: %d %s", path, w.Code, w.Body)
		}
		return page
	}
	first := load(admin+"?kind=first_archive", token)
	if first.From != nil || len(first.Items) != 2 || first.Items[0].ProjectID != 42 ||
		first.Items[0].CollectionStatus != "failed" || first.Items[1].ProjectID != project ||
		first.Items[1].VersionID != *original.VersionID || !first.Items[1].PublishedAt.Equal(original.PublishedAt) ||
		first.Items[1].CollectionStatus != "partial" || first.Items[1].RunID == nil || *first.Items[1].RunID != runID {
		t.Fatalf("first archives: %+v", first)
	}
	from := url.QueryEscape(original.PublishedAt.Add(time.Nanosecond).Format(time.RFC3339Nano))
	newVersions := load(admin+"?kind=new_version&from="+from, token)
	if len(newVersions.Items) != 1 || newVersions.Items[0].VersionID != *second.VersionID || newVersions.Items[0].RunID != nil {
		t.Fatalf("new versions: %+v", newVersions)
	}
	to := url.QueryEscape(second.PublishedAt.Format(time.RFC3339Nano))
	empty := load(admin+"?kind=new_version&to="+to, token)
	if empty.Items == nil || len(empty.Items) != 0 {
		t.Fatalf("exclusive upper bound: %+v", empty)
	}

	if _, err := db.Exec("UPDATE mirror.catalog_publication_operations SET published_at=$1 WHERE publication_id='thumbnail'", original.PublishedAt); err != nil {
		t.Fatal(err)
	}
	if third.ObservationID == nil || original.ObservationID == nil || *third.ObservationID <= *original.ObservationID {
		t.Fatal("test requires ordered observation IDs")
	}
	publicPage := get(public+"?kind=first_archive&limit=2", "")
	var publicFields api.ArchiveEventsPage[map[string]json.RawMessage]
	if publicPage.Code != 200 || json.Unmarshal(publicPage.Body.Bytes(), &publicFields) != nil || len(publicFields.Items) != 2 {
		t.Fatalf("public response: %d %s", publicPage.Code, publicPage.Body)
	}
	for _, item := range publicFields.Items {
		if len(item) != 5 || item["kind"] == nil || item["projectId"] == nil || item["versionId"] == nil ||
			item["publishedAt"] == nil || item["collectionStatus"] == nil {
			t.Fatalf("unexpected public fields: %v", item)
		}
	}
	one := load(public+"?kind=first_archive&limit=1", "")
	two := load(public+"?kind=first_archive&marker="+one.NextMarker, "")
	if one.NextMarker == "" || len(one.Items) != 1 || one.Items[0].ProjectID != 42 || len(two.Items) != 1 ||
		two.Items[0].ProjectID != project || two.Limit != 50 || two.NextMarker != "" || !one.To.Equal(two.To) ||
		one.From == nil || two.From == nil || !one.From.Equal(one.To.Add(-24*time.Hour)) || !one.From.Equal(*two.From) {
		t.Fatalf("pagination: %+v %+v", one, two)
	}
	pinnedTo := url.QueryEscape(one.To.Format(time.RFC3339Nano))
	previous := load(public+"?kind=first_archive&limit=1&to="+pinnedTo, "")
	if previous.NextMarker != one.NextMarker {
		t.Fatalf("return to first page changed the cursor: %+v", previous)
	}
	assertError(t, get(public+"?kind=new_version&marker="+one.NextMarker, ""), 400, "INVALID_MARKER")
	assertError(t, get(public+"?kind=first_archive&marker="+one.NextMarker+"&to="+to, ""), 400, "INVALID_MARKER")

	cursor := archiveEventsCursor{
		Version: 1, Resource: "archive-events", Kind: "first_archive", To: one.To,
		PublishedAt: one.Items[0].PublishedAt, ObservationID: *third.ObservationID,
	}
	for _, from := range []*time.Time{nil, new(one.To.Add(-48 * time.Hour))} {
		cursor.From = from
		raw, err := json.Marshal(cursor)
		if err != nil {
			t.Fatal(err)
		}
		marker := base64.RawURLEncoding.EncodeToString(raw)
		assertError(t, get(public+"?kind=first_archive&marker="+marker, ""), 400, "INVALID_MARKER")
	}

	if _, err := db.Exec("UPDATE mirror.catalog_publication_operations SET published_at=$1 WHERE publication_id='a'", one.To.Add(-48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	recentFirst := load(public+"?kind=first_archive&to="+pinnedTo, "")
	recentVersions := load(public+"?kind=new_version&to="+pinnedTo, "")
	if len(recentFirst.Items) != 1 || recentFirst.Items[0].ProjectID != 42 ||
		len(recentVersions.Items) != 1 || recentVersions.Items[0].VersionID != *second.VersionID {
		t.Fatalf("classification across window: %+v %+v", recentFirst, recentVersions)
	}

	ports.ArchiveEvents = nil
	unavailable, err := NewHandler(ports, false)
	if err != nil {
		t.Fatal(err)
	}
	assertError(t, request(t, unavailable, http.MethodGet, public+"?kind=first_archive"), 503, "SERVICE_UNAVAILABLE")
}
