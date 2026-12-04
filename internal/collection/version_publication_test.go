package collection

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/storage"
	"github.com/goplus/rescratch/internal/webserver"
	"github.com/goplus/rescratch/model"
)

func publicationArchive(t *testing.T, pg Postgres, repo string) HTTPArchive {
	t.Helper()
	objects, err := storage.OpenLocalObjects(storage.NewSnapshots(pg.DB), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	handler, err := storage.NewHandler(objects, "test-publication", []string{repo})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	return HTTPArchive{Client: server.Client(), BaseURL: server.URL, Token: "test-publication", MaxObjectBytes: 1 << 20}
}

func publicationRun(t *testing.T, pg Postgres, project int64, status string) uuid.UUID {
	t.Helper()
	run := uuid.New()
	_, err := pg.DB.ExecContext(t.Context(), `
		INSERT INTO mirror.collection_runs (run_id,config_path,config_sha256,configured_project_count,status,started_at,requested_rps,worker_count)
		VALUES ($1,'fixture',$2,1,'running',NOW(),1,1)`, run, objectOf([]byte("fixture")).SHA256)
	if err != nil {
		t.Fatal(err)
	}
	_, err = pg.DB.ExecContext(t.Context(), `
		INSERT INTO mirror.collection_run_results (run_id,project_id,status,attempt_count) VALUES ($1,$2,$3,1)`, run, project, status)
	if err != nil {
		t.Fatal(err)
	}
	return run
}

func finishPublicationRun(t *testing.T, pg Postgres, run uuid.UUID) {
	t.Helper()
	if done, err := pg.Finish(t.Context(), run); err != nil || !done {
		t.Fatalf("finish publication round = %v, %v", done, err)
	}
}

func testPendingPublication(t *testing.T, pg Postgres) {
	ctx := t.Context()
	const project = 7010
	const repo = "scratch-7010"
	const modified = "2026-01-01T00:00:00Z"
	archive := publicationArchive(t, pg, repo)
	publisher := SnapshotPublisher{Postgres: pg, Archive: archive}
	assetBytes := []byte("fixture asset")
	assetName := fmt.Sprintf("%x.svg", md5.Sum(assetBytes))
	source := []byte(fmt.Sprintf(`{"targets":[{"costumes":[{"md5ext":%q}]}]}`, assetName))
	var sourceRequests atomic.Int32
	var assetsReady atomic.Bool
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metadata/7010":
			fmt.Fprintf(w, `{"id":7010,"public":true,"history":{"modified":%q},"stats":{"views":2}}`, modified)
		case "/project/7010":
			sourceRequests.Add(1)
			_, _ = w.Write(source)
		case "/asset/" + assetName + "/get/", "/backup/" + assetName + "/get/":
			if assetsReady.Load() {
				_, _ = w.Write(assetBytes)
			} else {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		case "/thumbnail/7010_480x360.png":
			w.WriteHeader(http.StatusNotFound)
		default:
			t.Errorf("unexpected upstream request: %s", r.URL.Path)
		}
	}))
	defer upstream.Close()
	collector := Collector{Snapshots: &publisher, Archive: archive, MetadataTTL: time.Minute,
		Scratch: Scratch{Client: upstream.Client(), Gate: &testGate{}, Audit: pg.Audit, Attempts: 1, MaxBytes: 1 << 20,
			MetadataURL: upstream.URL + "/metadata", ProjectURL: upstream.URL + "/project", ProjectHost: "127.0.0.1",
			AssetURL: upstream.URL + "/asset", BackupURL: upstream.URL + "/backup", ThumbnailURL: upstream.URL + "/thumbnail"},
		PutThumbnail: func(context.Context, Object, []byte) error { return errors.New("unexpected thumbnail") },
	}
	first := publicationRun(t, pg, project, "pending")
	if err := collector.RunRound(ctx, pg, first, 1, 1); err != nil {
		t.Fatal(err)
	}
	state, err := pg.projectState(ctx, project)
	if err != nil || state.Exists || state.Pending == nil || state.Pending.SourceSHA256 != objectOf(source).SHA256 {
		t.Fatalf("pending first source = %+v, err = %v", state, err)
	}
	assertPending := func() {
		t.Helper()
		got, err := pg.projectState(ctx, project)
		if err != nil || got.Pending == nil || got.Pending.SourceSHA256 != state.Pending.SourceSHA256 {
			t.Fatalf("newer pending source was lost: %+v, %v", got, err)
		}
	}

	older := Result{RepoID: repo, Source: File{Path: "project.json", Object: objectOf([]byte(`{"targets":[]}`))},
		ObservedAt: state.Pending.ObservedAt.Add(-time.Minute), Modified: state.Pending.Modified,
		Status: model.CollectionResultFailed, ErrorCode: "ASSET_UNCONFIRMED", KeepPendingSource: true}
	oldCollecting := publicationRun(t, pg, project, "collecting")
	if err := archive.Put(ctx, repo, older.Source.Object, "", []byte(`{"targets":[]}`)); err != nil {
		t.Fatal(err)
	}
	if err := publisher.Publish(ctx, oldCollecting, project, older); err != nil {
		t.Fatal(err)
	}
	finishPublicationRun(t, pg, oldCollecting)
	assertPending()
	older.KeepPendingSource = false
	older.Status, older.ErrorCode, older.FilesComplete = model.CollectionResultComplete, "", true
	older.Files = []File{older.Source}
	oldPublished := publicationRun(t, pg, project, "collecting")
	if err := publisher.Publish(ctx, oldPublished, project, older); err != nil {
		t.Fatal(err)
	}
	finishPublicationRun(t, pg, oldPublished)
	assertPending()

	assetsReady.Store(true)
	second := publicationRun(t, pg, project, "pending")
	if err := collector.RunRound(ctx, pg, second, 1, 1); err != nil {
		t.Fatal(err)
	}
	state, err = pg.projectState(ctx, project)
	if err != nil || state.Pending != nil || state.VerifiedModified == nil || state.VerifiedModified.UTC().Format(time.RFC3339) != modified ||
		sourceRequests.Load() != 1 || state.Source.SHA256 != objectOf(source).SHA256 || len(state.Files) != 2 {
		t.Fatalf("recovered source = %+v, downloads = %d, err = %v", state, sourceRequests.Load(), err)
	}
	var status, code string
	if err := pg.DB.QueryRowContext(ctx, `SELECT status,error_code FROM mirror.collection_run_results WHERE run_id=$1`, second).
		Scan(&status, &code); err != nil || status != "failed" || code != "THUMBNAIL_UNAVAILABLE" {
		t.Fatalf("thumbnail outcome = %s/%s, %v", status, code, err)
	}
	newModified := state.VerifiedModified.Add(time.Hour)
	failedRun := publicationRun(t, pg, project, "collecting")
	failed := Result{Status: model.CollectionResultFailed, ErrorCode: "PROJECT_FILE_UNAVAILABLE", RepoID: repo,
		ObservedAt: time.Now().Add(time.Minute), Modified: &newModified}
	if err := publisher.Publish(ctx, failedRun, project, failed); err != nil {
		t.Fatal(err)
	}
	finishPublicationRun(t, pg, failedRun)
	afterFailure, err := pg.projectState(ctx, project)
	if err != nil || afterFailure.VerifiedModified == nil || !afterFailure.VerifiedModified.Equal(*state.VerifiedModified) {
		t.Fatalf("source failure advanced watermark: %+v, %v", afterFailure, err)
	}
}

func testVersionPublication(t *testing.T, pg Postgres) {
	ctx := t.Context()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	reader, err := webserver.NewPostgreSQLReader(pg.DB)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		versions string
		times    []int
	}{
		{"reverted", "ABA", []int{0, 1, 2}},
		{"same timestamp", "AABC", []int{0, 2, 2, 1}},
		{"merged switch", "ABB", []int{0, 2, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var project int64
			if err := pg.DB.QueryRowContext(ctx, "SELECT COALESCE(max(project_id),7000)+1 FROM mirror.projects").Scan(&project); err != nil {
				t.Fatal(err)
			}
			repo := "scratch-" + strconv.FormatInt(project, 10)
			archive := publicationArchive(t, pg, repo)
			publisher := SnapshotPublisher{Postgres: pg, Archive: archive}
			if err := archive.EnsureRepo(ctx, repo); err != nil {
				t.Fatal(err)
			}
			var priorHistory int64
			var heads []string
			var sources []string
			for i, label := range tc.versions {
				at := t0.Add(time.Duration(tc.times[i]) * time.Hour)
				data := []byte(fmt.Sprintf(`{"targets":[],"tag":%q}`, string(label)))
				source := File{Path: "project.json", Object: objectOf(data)}
				if err := archive.Put(ctx, repo, source.Object, "", data); err != nil {
					t.Fatal(err)
				}
				result := Result{Status: model.CollectionResultComplete, RepoID: repo,
					Source: source, Files: []File{source}, FilesComplete: true, ObservedAt: at, Modified: &at,
					Metadata: []byte(fmt.Sprintf(`{"public":true,"title":%q,"stats":{"views":%d}}`, string(label), i/2))}
				run := publicationRun(t, pg, project, "collecting")
				if err := publisher.Publish(ctx, run, project, result); err != nil {
					t.Fatal(err)
				}
				finishPublicationRun(t, pg, run)
				head, err := archive.mainHead(ctx, repo)
				if err != nil || head == nil {
					t.Fatalf("main head = %v, %v", head, err)
				}
				heads = append(heads, *head)
				sources = append(sources, source.SHA256)
				if i == len(tc.versions)-2 {
					before, err := reader.ResolveRevision(ctx, project, webserver.Revision{})
					if err != nil {
						t.Fatal(err)
					}
					priorHistory = before.HistoryID
				}
			}
			items, err := reader.ListProjectVersions(ctx, project, webserver.HistoryFilter{Limit: 10})
			if err != nil {
				t.Fatal(err)
			}
			latest, err := reader.ResolveRevision(ctx, project, webserver.Revision{})
			if err != nil {
				t.Fatal(err)
			}
			state, err := pg.projectState(ctx, project)
			if err != nil || state.Source.SHA256 != latest.VersionID {
				t.Fatalf("current source = %s, ~0 = %s, err = %v", state.Source.SHA256, latest.VersionID, err)
			}
			wantMetrics := 2
			if tc.name == "merged switch" {
				wantMetrics = 3
			}
			var metricCount int
			if err := pg.DB.QueryRowContext(ctx, "SELECT count(*) FROM mirror.project_metric_history WHERE project_id=$1", project).
				Scan(&metricCount); err != nil || metricCount != wantMetrics {
				t.Fatalf("metric history = %d, %v", metricCount, err)
			}
			switch tc.name {
			case "reverted":
				if len(items) != 3 || heads[0] == heads[2] || latest.VersionID != sources[0] || items[0].Reason != "content_reverted" {
					t.Fatalf("reversion: head = %v, history = %+v", heads, items)
				}
			case "same timestamp":
				if len(items) != 4 || heads[0] != heads[1] || heads[2] != heads[3] || latest.HistoryID != priorHistory ||
					items[1].HistoryID <= priorHistory || latest.VersionID != sources[2] ||
					(state.VerifiedModified == nil || !state.VerifiedModified.Equal(t0.Add(2*time.Hour))) {
					t.Fatalf("same timestamp: head = %v, history = %+v, state = %+v", heads, items, state)
				}
				at := t0.Add(90 * time.Minute)
				resolved, err := reader.ResolveRevision(ctx, project, webserver.Revision{At: &at})
				if err != nil || resolved.VersionID != sources[3] {
					t.Fatalf("historical time resolve = %+v, %v", resolved, err)
				}
				for i, want := range []struct {
					title string
					views int64
				}{{"B", 1}, {"A", 0}, {"C", 1}, {"A", 0}} {
					detail, err := reader.GetHistoryEvent(ctx, project, items[i].HistoryID)
					if err != nil || detail.Attributes == nil || detail.Attributes.Title == nil || *detail.Attributes.Title != want.title ||
						detail.Metrics == nil || detail.Metrics.Views == nil || *detail.Metrics.Views != want.views {
						t.Fatalf("event %d: attributes=%+v metrics=%+v err=%v, want %+v", i, detail.Attributes, detail.Metrics, err, want)
					}
				}
				var lateTitle string
				err = pg.DB.QueryRowContext(ctx, `
					SELECT title FROM mirror.project_attribute_history
					WHERE project_id=$1 AND valid_from<=$2 AND valid_to>$2`, project, at).Scan(&lateTitle)
				if err != nil || lateTitle != "C" {
					t.Fatalf("late attribute interval = %q, %v", lateTitle, err)
				}
				var title, status string
				var since time.Time
				checkStatus := func(wantStatus string, wantSince time.Time) {
					t.Helper()
					err := pg.DB.QueryRowContext(ctx, "SELECT title,status,status_since FROM mirror.projects WHERE project_id=$1", project).
						Scan(&title, &status, &since)
					if err != nil || title != "B" || status != wantStatus || !since.Equal(wantSince) {
						t.Fatalf("current title=%q status=%q since=%s err=%v", title, status, since, err)
					}
				}
				checkStatus("active", t0)
				for _, check := range []struct {
					hour     int
					status   string
					since    int
					metadata json.RawMessage
				}{
					{1, "active", 0, nil},
					{3, "error", 3, nil},
					{4, "error", 3, nil},
					{5, "active", 5, json.RawMessage(`{"public":true,"title":"B"}`)},
				} {
					run := publicationRun(t, pg, project, "collecting")
					result := Result{Status: model.CollectionResultFailed, ObservedAt: t0.Add(time.Duration(check.hour) * time.Hour),
						ErrorCode: "PUBLIC_STATUS_UNCONFIRMED"}
					if check.metadata != nil {
						result.Metadata, result.ErrorCode = check.metadata, "PROJECT_FILE_FORBIDDEN"
					}
					if err := publisher.Publish(ctx, run, project, result); err != nil {
						t.Fatal(err)
					}
					finishPublicationRun(t, pg, run)
					checkStatus(check.status, t0.Add(time.Duration(check.since)*time.Hour))
				}
			case "merged switch":
				if len(items) != 2 || heads[1] != heads[2] || latest.VersionID != sources[1] {
					t.Fatalf("merged switch: head = %v, history = %+v", heads, items)
				}
				if _, err := reader.GetHistoryEvent(ctx, project, priorHistory); !errors.Is(err, webserver.ErrHistoryNotFound) {
					t.Fatalf("merged history lookup = %v", err)
				}
				if _, err := reader.GetVersion(ctx, project, sources[1]); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func testOlderVersionAssets(t *testing.T, pg Postgres) {
	ctx := t.Context()
	const project = 7020
	const repo = "scratch-7020"
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	archive := publicationArchive(t, pg, repo)
	publisher := SnapshotPublisher{Postgres: pg, Archive: archive}
	if err := archive.EnsureRepo(ctx, repo); err != nil {
		t.Fatal(err)
	}
	put := func(path, md5 string, data []byte) File {
		t.Helper()
		file := File{Path: path, Object: objectOf(data)}
		if err := archive.Put(ctx, repo, file.Object, md5, data); err != nil {
			t.Fatal(err)
		}
		return file
	}
	assetData := []byte("late asset")
	digest := fmt.Sprintf("%x", md5.Sum(assetData))
	asset := put(digest+".svg", digest, assetData)
	a := put("project.json", "", []byte(fmt.Sprintf(`{"targets":[{"costumes":[{"md5ext":%q}]}]}`, asset.Path)))
	b := put("project.json", "", []byte(`{"targets":[]}`))
	publish := func(at time.Time, source File, assets []string, files []File, missing []model.MissingAsset) uuid.UUID {
		t.Helper()
		status := model.CollectionResultComplete
		if len(missing) != 0 {
			status = model.CollectionResultPartial
		}
		run := publicationRun(t, pg, project, "collecting")
		result := Result{Status: status, RepoID: repo, Source: source, ObservedAt: at, Modified: &at,
			Assets: assets, Files: files, Missing: missing, FilesComplete: len(missing) == 0}
		if err := publisher.Publish(ctx, run, project, result); err != nil {
			t.Fatal(err)
		}
		finishPublicationRun(t, pg, run)
		return run
	}
	missing := []model.MissingAsset{{MD5Ext: asset.Path, Reason: model.MissingAssetReasonMissing}}
	first := publish(t0, a, []string{asset.Path}, []File{a}, missing)
	publish(t0.Add(3*time.Hour), b, nil, []File{b}, nil)
	head, err := archive.mainHead(ctx, repo)
	if err != nil || head == nil {
		t.Fatalf("read main: %v, %v", head, err)
	}
	publish(t0.Add(time.Hour), a, []string{asset.Path}, []File{a, asset}, nil)
	publish(t0.Add(2*time.Hour), a, []string{asset.Path}, []File{a}, missing)

	var best, mode string
	var count, missingCount, firstMissing int
	err = pg.DB.QueryRowContext(ctx, `
		SELECT v.commit_id,c.mode,v.asset_count,v.missing_asset_count,r.missing_asset_count
		FROM mirror.project_versions v JOIN mirror.repository_commits c USING (repo_id,commit_id)
		JOIN mirror.collection_run_results r ON r.project_id=v.project_id AND r.run_id=$3
		WHERE v.project_id=$1 AND v.version_id=$2`, project, a.SHA256, first).
		Scan(&best, &mode, &count, &missingCount, &firstMissing)
	if err != nil || mode != "detached" || count != 1 || missingCount != 0 || firstMissing != 1 {
		t.Fatalf("best version = %s/%s, assets = %d/%d, first missing = %d, err = %v", best, mode, count, missingCount, firstMissing, err)
	}
	current, err := archive.mainHead(ctx, repo)
	if err != nil || current == nil || *current != *head {
		t.Fatalf("late snapshots changed main: %v, err = %v", current, err)
	}
	reader, err := webserver.NewPostgreSQLReader(pg.DB)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.GetVersionAsset(ctx, project, a.SHA256, asset.Path); err != nil {
		t.Fatal(err)
	}
}
