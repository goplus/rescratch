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

	archiveapi "github.com/goplus/rescratch/api/archive"
	api "github.com/goplus/rescratch/api/web"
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
	at := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	seed := func(id int64, version string) api.ArchiveEvent {
		t.Helper()
		at = at.Add(time.Second)
		v := fmt.Sprintf("%x", sha256.Sum256([]byte(version)))
		if _, err := db.Exec(`INSERT INTO archive.projects(project_id) VALUES($1) ON CONFLICT DO NOTHING`, id); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO archive.project_versions(project_id,version,format,archived_at)
 VALUES($1,decode($2,'hex'),'scratch3_json',$3) ON CONFLICT DO NOTHING`, id, v, at); err != nil {
			t.Fatal(err)
		}
		return api.ArchiveEvent{ProjectID: id, VersionID: v, PublishedAt: at}
	}
	original := seed(project, "a")
	second := seed(project, "b")
	seed(project, "a")
	seed(42, "c")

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
		first.Items[0].CollectionStatus != "archived" || first.Items[1].ProjectID != project ||
		first.Items[1].VersionID != original.VersionID || !first.Items[1].PublishedAt.Equal(original.PublishedAt) ||
		first.Items[1].CollectionStatus != "archived" || first.Items[1].RunID != nil {
		t.Fatalf("first archives: %+v", first)
	}
	from := url.QueryEscape(original.PublishedAt.Add(time.Nanosecond).Format(time.RFC3339Nano))
	newVersions := load(admin+"?kind=new_version&from="+from, token)
	if len(newVersions.Items) != 1 || newVersions.Items[0].VersionID != second.VersionID || newVersions.Items[0].RunID != nil {
		t.Fatalf("new versions: %+v", newVersions)
	}
	to := url.QueryEscape(second.PublishedAt.Format(time.RFC3339Nano))
	empty := load(admin+"?kind=new_version&to="+to, token)
	if empty.Items == nil || len(empty.Items) != 0 {
		t.Fatalf("exclusive upper bound: %+v", empty)
	}

	if _, err := db.Exec("UPDATE archive.project_versions SET archived_at=$1 WHERE project_id=42", original.PublishedAt); err != nil {
		t.Fatal(err)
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
	if one.NextMarker == "" || len(one.Items) != 1 || one.Items[0].ProjectID != project || len(two.Items) != 1 ||
		two.Items[0].ProjectID != 42 || two.Limit != 50 || two.NextMarker != "" || !one.To.Equal(two.To) ||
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
		Version: 2, Resource: "archive-events", Kind: "first_archive", To: one.To,
		PublishedAt: one.Items[0].PublishedAt, ProjectID: project, VersionID: original.VersionID,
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

	if _, err := db.Exec("UPDATE archive.project_versions SET archived_at=$1 WHERE version=decode($2,'hex')", one.To.Add(-48*time.Hour), original.VersionID); err != nil {
		t.Fatal(err)
	}
	recentFirst := load(public+"?kind=first_archive&to="+pinnedTo, "")
	recentVersions := load(public+"?kind=new_version&to="+pinnedTo, "")
	if len(recentFirst.Items) != 1 || recentFirst.Items[0].ProjectID != 42 ||
		len(recentVersions.Items) != 1 || recentVersions.Items[0].VersionID != second.VersionID {
		t.Fatalf("classification across window: %+v %+v", recentFirst, recentVersions)
	}

	// Two new versions of the same project in one microsecond need the digest as a tie-breaker.
	third := seed(project, "third")
	if _, err := db.Exec(`UPDATE archive.project_versions SET archived_at=$1 WHERE version=decode($2,'hex')`, second.PublishedAt, third.VersionID); err != nil {
		t.Fatal(err)
	}
	firstPage := load(public+"?kind=new_version&limit=1", "")
	nextPage := load(public+"?kind=new_version&limit=1&marker="+firstPage.NextMarker, "")
	if firstPage.NextMarker == "" || len(firstPage.Items) != 1 || len(nextPage.Items) != 1 || nextPage.NextMarker != "" || firstPage.Items[0].VersionID <= nextPage.Items[0].VersionID {
		t.Fatal(firstPage, nextPage)
	}
	ports.ArchiveEvents = nil
	unavailable, err := NewHandler(ports, false)
	if err != nil {
		t.Fatal(err)
	}
	assertError(t, request(t, unavailable, http.MethodGet, public+"?kind=first_archive"), 503, "SERVICE_UNAVAILABLE")
}
