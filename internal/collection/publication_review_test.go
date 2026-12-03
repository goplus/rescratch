package collection

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goplus/rescratch/model"
)

func testSnapshotObjectRepair(t *testing.T, pg Postgres) {
	for _, tc := range []struct {
		name    string
		project int64
		changed bool
		cancel  bool
	}{
		{"repair exact original", 7040, false, false},
		{"recreated bytes differ", 7041, true, false},
		{"cancel after repair", 7043, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			repo := fmt.Sprintf("scratch-%d", tc.project)
			archive := publicationArchive(t, pg, repo)
			publisher := SnapshotPublisher{Postgres: pg, Archive: archive}
			if err := archive.EnsureRepo(ctx, repo); err != nil {
				t.Fatal(err)
			}
			original := []byte(`{"targets":[]}`)
			source := File{Path: "project.json", Object: objectOf(original)}
			result := Result{Status: model.CollectionResultComplete, RepoID: repo, Source: source,
				Files: []File{source}, FilesComplete: true, ObservedAt: time.Now().UTC()}
			if err := archive.Put(ctx, repo, source.Object, "", original); err != nil {
				t.Fatal(err)
			}
			run := publicationRun(t, pg, tc.project, "collecting")
			request, err := json.Marshal(snapshotRequest{Mode: model.CommitModeMain, ExpectedHead: json.RawMessage("null"),
				Files: []model.RepositoryFile{{Path: source.Path, SHA256: source.SHA256, Size: source.Size}}})
			if err != nil {
				t.Fatal(err)
			}
			payload, err := json.Marshal(result)
			if err != nil {
				t.Fatal(err)
			}
			operation := run.String() + "-original"
			plan := model.SyncCommitPlan{RunID: run, ProjectID: tc.project, RepoID: repo, OperationID: operation, Request: request, Publication: payload}
			if err := publisher.save(ctx, plan); err != nil {
				t.Fatal(err)
			}
			if _, err := pg.DB.ExecContext(ctx, `
				UPDATE mirror.blobs SET verification_status='missing' WHERE blob_id=(
					SELECT blob_id FROM mirror.repository_objects WHERE repo_id=$1 AND sha256=$2
				)`, repo, source.SHA256); err != nil {
				t.Fatal(err)
			}
			var downloads atomic.Int32
			upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case fmt.Sprintf("/metadata/%d", tc.project):
					fmt.Fprintf(w, `{"id":%d,"public":true}`, tc.project)
				case fmt.Sprintf("/project/%d", tc.project):
					downloads.Add(1)
					if tc.changed {
						_, _ = w.Write([]byte(`{"targets":[],"new":true}`))
						return
					}
					_, _ = w.Write(original)
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer upstream.Close()
			collector := Collector{Snapshots: &publisher, Archive: archive, MetadataTTL: time.Minute,
				Scratch: Scratch{Client: upstream.Client(), Gate: &testGate{}, Audit: pg.Audit, Attempts: 1, MaxBytes: 1 << 20,
					MetadataURL: upstream.URL + "/metadata", ProjectURL: upstream.URL + "/project", ProjectHost: "127.0.0.1"},
				PutThumbnail: func(context.Context, Object, []byte) error { return nil },
			}
			if tc.cancel {
				attemptCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				publisher.repair = func(ctx context.Context, plan model.SyncCommitPlan, files []model.RepositoryFile, source File) error {
					if err := collector.repairSnapshot(ctx, plan, files, source); err != nil {
						return err
					}
					cancel()
					return nil
				}
				if handled, err := publisher.Replay(attemptCtx, run, tc.project); !handled || !errors.Is(err, context.Canceled) {
					t.Fatalf("cancelled replay: handled=%t err=%v", handled, err)
				}
				task, err := publisher.task(ctx, run, tc.project)
				if err != nil || task.status != "collecting" || task.plan.OperationID != operation {
					t.Fatalf("cancelled task: %+v err=%v", task, err)
				}
			}
			if err := collector.ResumeRound(ctx, pg, run, 1, 1, []byte("fixture")); err != nil {
				t.Fatal(err)
			}
			var status, code, operationID string
			var commits, plans, listedObjects int
			err = pg.DB.QueryRowContext(ctx, `
				SELECT r.status,COALESCE(r.error_code,''),
				       (SELECT count(*) FROM mirror.repository_commits WHERE repo_id=$2),
				       COALESCE((SELECT operation_id FROM mirror.repository_commits WHERE repo_id=$2),''),
				       (SELECT count(*) FROM mirror.sync_commit_plans WHERE run_id=$1),
				       (SELECT count(*) FROM mirror.repository_objects WHERE repo_id=$2)
				FROM mirror.collection_run_results r WHERE r.run_id=$1`, run, repo).
				Scan(&status, &code, &commits, &operationID, &plans, &listedObjects)
			if err != nil || downloads.Load() != 1 || plans != 0 || listedObjects != 1 {
				t.Fatalf("downloads=%d plans=%d objects=%d err=%v", downloads.Load(), plans, listedObjects, err)
			}
			if tc.changed {
				if status != "failed" || code != "OBJECT_REQUIRED" || commits != 0 {
					t.Fatalf("unrepairable plan: %s/%s, commits=%d", status, code, commits)
				}
			} else if status != "complete" || commits != 1 || operationID != operation {
				t.Fatalf("repaired plan: %s/%s, commits=%d operation=%s", status, code, commits, operationID)
			}
		})
	}
}

func testUnchangedPublication(t *testing.T, pg Postgres) {
	ctx := t.Context()
	const project = 7042
	const repo = "scratch-7042"
	archive := publicationArchive(t, pg, repo)
	publisher := SnapshotPublisher{Postgres: pg, Archive: archive}
	if err := archive.EnsureRepo(ctx, repo); err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(time.Hour), t0.Add(2*time.Hour)
	thumbnail := objectOf([]byte("fixture thumbnail"))
	if _, err := pg.DB.ExecContext(ctx, `
		INSERT INTO mirror.blobs (blob_kind,hash_algorithm,content_hash,object_key,byte_size,first_seen_at,last_seen_at)
		VALUES ('thumbnail','sha256',$1,'fixture/7042',$2,NOW(),NOW())`, thumbnail.SHA256, thumbnail.Size); err != nil {
		t.Fatal(err)
	}
	oldBytes := []byte(`{"targets":[],"old":true}`)
	old := File{Path: "project.json", Object: objectOf(oldBytes)}
	data := []byte(`{"targets":[]}`)
	source := File{Path: "project.json", Object: objectOf(data)}
	assetData := []byte("asset")
	assetMD5 := fmt.Sprintf("%x", md5.Sum(assetData))
	asset := File{Path: assetMD5 + ".svg", Object: objectOf(assetData)}
	if err := archive.Put(ctx, repo, old.Object, "", oldBytes); err != nil {
		t.Fatal(err)
	}
	if err := archive.Put(ctx, repo, source.Object, "", data); err != nil {
		t.Fatal(err)
	}
	if err := archive.Put(ctx, repo, asset.Object, assetMD5, assetData); err != nil {
		t.Fatal(err)
	}
	publish := func(result Result) {
		t.Helper()
		run := publicationRun(t, pg, project, "collecting")
		if err := publisher.Publish(ctx, run, project, result); err != nil {
			t.Fatal(err)
		}
		finishPublicationRun(t, pg, run)
	}
	publish(Result{Status: model.CollectionResultFailed, ErrorCode: "ASSET_UNCONFIRMED", KeepPendingSource: true,
		ObservedAt: t0, Modified: &t0, RepoID: repo, Source: old})
	result := Result{Status: model.CollectionResultComplete, ObservedAt: t1, Modified: &t1, RepoID: repo,
		Metadata: []byte(`{"public":true,"title":"same"}`), Source: source, Files: []File{source, asset}, Assets: []string{asset.Path},
		FilesComplete: true, Thumbnail: thumbnail}
	publish(result)
	assetRevisions := func() [2]string {
		t.Helper()
		var revisions [2]string
		err := pg.DB.QueryRowContext(ctx, `
			SELECT a.xmin::text,va.xmin::text
			FROM mirror.project_version_assets va JOIN mirror.assets a USING (md5ext)
			WHERE va.project_id=$1 AND va.version_id=$2 AND va.md5ext=$3`,
			project, source.SHA256, asset.Path).Scan(&revisions[0], &revisions[1])
		if err != nil {
			t.Fatal(err)
		}
		return revisions
	}
	if _, err := pg.DB.ExecContext(ctx, `
		CREATE FUNCTION mirror.reject_history_rebuild() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'unchanged version rebuilt history'; END $$;
		CREATE TRIGGER reject_history_rebuild BEFORE DELETE ON mirror.version_history
		FOR EACH STATEMENT EXECUTE FUNCTION mirror.reject_history_rebuild()`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pg.DB.ExecContext(context.WithoutCancel(ctx), "DROP FUNCTION mirror.reject_history_rebuild() CASCADE"); err != nil {
			t.Error(err)
		}
	})
	before := assetRevisions()
	publish(result)
	if after := assetRevisions(); after != before {
		t.Fatalf("unchanged asset rows rewritten: %v -> %v", before, after)
	}
	result.ObservedAt, result.Modified = t2, &t2
	publish(result)
	if after := assetRevisions(); after[0] == before[0] || after[1] == before[1] {
		t.Fatalf("asset timestamps were not updated: %v -> %v", before, after)
	}

	var requests atomic.Int32
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/metadata/7042" {
			t.Errorf("unexpected request for unchanged project: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		fmt.Fprintf(w, `{"id":7042,"public":true,"title":"same","history":{"modified":%q}}`, t2.Format(time.RFC3339))
	}))
	defer upstream.Close()
	collector := Collector{Snapshots: &publisher, Archive: archive, MetadataTTL: time.Minute,
		Scratch: Scratch{Client: upstream.Client(), Gate: &testGate{}, Audit: pg.Audit, Attempts: 1, MaxBytes: 1 << 20,
			MetadataURL: upstream.URL + "/metadata", ProjectURL: upstream.URL + "/project", ProjectHost: "127.0.0.1",
			ThumbnailURL: upstream.URL + "/thumbnail"},
		PutThumbnail: func(context.Context, Object, []byte) error { return nil },
	}
	run := publicationRun(t, pg, project, "pending")
	if err := collector.RunRound(ctx, pg, run, 1, 1); err != nil {
		t.Fatal(err)
	}
	state, err := pg.projectState(ctx, project)
	if err != nil || requests.Load() != 1 || state.Pending == nil || state.Pending.SourceSHA256 != old.SHA256 ||
		state.ThumbnailModified == nil || !state.ThumbnailModified.Equal(t2) {
		t.Fatalf("requests=%d state=%+v err=%v", requests.Load(), state, err)
	}
	var origin time.Time
	var verifiedRun string
	err = pg.DB.QueryRowContext(ctx, `
		SELECT origin.observed_at,verified.run_id
		FROM mirror.project_attribute_history h
		JOIN mirror.observations origin ON origin.observation_id=h.source_observation_id
		JOIN mirror.observations verified ON verified.observation_id=h.thumbnail_observation_id
		WHERE h.project_id=$1 AND h.valid_to IS NULL`, project).Scan(&origin, &verifiedRun)
	if err != nil || !origin.Equal(t1) || verifiedRun != run.String() {
		t.Fatalf("attribute origin=%s thumbnail verification run=%s err=%v", origin, verifiedRun, err)
	}
}
