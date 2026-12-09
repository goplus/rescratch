package web

import (
	"bytes"
	"crypto/md5"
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
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/goplus/rescratch/internal/web/query"
)

func TestArchiveEventsThroughWeb(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	snapshots := storage.NewSnapshots(db)
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(snapshots, backend)
	t.Cleanup(func() { _ = objects.Close() })
	catalogService := storage.NewCatalog(db, objects)
	reader, err := query.New(db)
	if err != nil {
		t.Fatal(err)
	}
	const token = "archive-events-test-admin"
	authorizer, err := NewTokenAuthorizer(token)
	if err != nil {
		t.Fatal(err)
	}
	ports := testPorts(reader, objects)
	ports.ArchiveEvents = reader
	h, err := NewHandler(ports, false, WithAdminAuthorizer(authorizer))
	if err != nil {
		t.Fatal(err)
	}
	const project int64 = 9007199254740993
	runID := uuid.New()
	assetBytes := []byte("<svg/>")
	asset := archive.PublishedAsset{MD5Ext: fmt.Sprintf("%x.svg", md5.Sum(assetBytes)), Status: "missing"}
	observed := time.Now().UTC().Add(-time.Hour)
	var head *string
	upload := func(repo, path string, body []byte) archive.File {
		t.Helper()
		file := archive.File{Path: path, SHA256: fmt.Sprintf("%x", sha256.Sum256(body)), Size: int64(len(body))}
		md5Digest := ""
		if path != "project.json" {
			md5Digest = fmt.Sprintf("%x", md5.Sum(body))
		}
		if _, err := objects.Upload(ctx, repo, file.SHA256, md5Digest, file.Size, bytes.NewReader(body)); err != nil {
			t.Fatal(err)
		}
		return file
	}
	makePublication := func(id int64, source string, observedAt time.Time) archive.ProjectPublication {
		t.Helper()
		repo := storage.RepoID(id)
		if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
			t.Fatal(err)
		}
		file := upload(repo, "project.json", []byte(source))
		return archive.ProjectPublication{
			RepoID: repo, ObservedAt: observedAt, Status: "complete", Result: "ok",
			Metadata: &archive.Metadata{ID: id, Public: new(true)},
			Source:   &archive.Source{File: file, Format: "scratch3_json"},
			Snapshot: &archive.PublicationSnapshot{Kind: "replace", ExpectedHead: head, Files: []archive.File{file}},
		}
	}
	publish := func(key string, p archive.ProjectPublication, wantCreated bool) archive.PublicationReceipt {
		t.Helper()
		receipt, created, err := catalogService.Publish(ctx, "test-publisher", key, p.Metadata.ID, p)
		if err != nil || created != wantCreated {
			t.Fatalf("publish %s created=%v: %v", key, created, err)
		}
		head, err = snapshots.MainHead(ctx, p.RepoID)
		if err != nil {
			t.Fatal(err)
		}
		return receipt
	}
	a := makePublication(project, "{}", observed)
	a.Status, a.Assets = "partial", []archive.PublishedAsset{asset}
	a.Provenance = &archive.Provenance{RunID: new(runID.String())}
	original := publish("a", a, true)
	if replay := publish("a", a, false); !replay.PublishedAt.Equal(original.PublishedAt) {
		t.Fatal("replay changed timestamp")
	}

	b := makePublication(project, "{ }", observed.Add(-time.Minute))
	second := publish("b", b, true)
	a.Snapshot.ExpectedHead = head
	a.ObservedAt = observed.Add(time.Minute)
	publish("a-again", a, true)
	a.Snapshot.ExpectedHead = head
	a.ObservedAt = observed.Add(2 * time.Minute)
	a.Status = "complete"
	f := upload(a.RepoID, asset.MD5Ext, assetBytes)
	a.Assets = []archive.PublishedAsset{{MD5Ext: asset.MD5Ext, Status: "ok", Object: &archive.Object{SHA256: f.SHA256, Size: f.Size}}}
	a.Snapshot.Files = append(a.Snapshot.Files, f)
	publish("a-repaired", a, true)

	metadata := archive.ProjectPublication{RepoID: a.RepoID, Metadata: a.Metadata, ObservedAt: observed, Result: "error", Status: "failed"}
	publish("metadata", metadata, true)
	head = nil
	other := makePublication(42, "{  }", observed)
	if _, err := db.Exec("ALTER TABLE mirror.catalog_publication_operations ADD CHECK (publication_id <> 'rolled-back')"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := catalogService.Publish(ctx, "test-publisher", "rolled-back", 42, other); err == nil {
		t.Fatal("publication should have rolled back")
	}
	other.Status, other.ErrorCode = "failed", "THUMBNAIL_UNAVAILABLE"
	third := publish("thumbnail", other, true)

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
