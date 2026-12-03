package collection

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/storage"
	"github.com/goplus/rescratch/model"
	"github.com/lib/pq"
)

func testSnapshotPublication(t *testing.T, pg Postgres, manifest []byte, digest string) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	run, err := pg.Start(ctx, "fixture.txt", manifest, digest, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	// 仅保留一个已领取任务和一个已结算任务，用同一轮次验证恢复。
	if _, err = pg.DB.ExecContext(ctx, `UPDATE mirror.collection_run_results SET status='complete',finished_at=NOW() WHERE run_id=$1 AND project_id<>2`, run); err != nil {
		t.Fatal(err)
	}
	if tasks, err := pg.Claim(ctx, run, 1); err != nil || len(tasks) != 1 || tasks[0].ProjectID != 2 {
		t.Fatalf("claim = %v, %v", tasks, err)
	}

	snapshots := storage.NewSnapshots(pg.DB)
	objects, err := storage.OpenLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	repo := "scratch-publication"
	const token = "local-publication-token"
	handler, err := storage.NewHandler(objects, token, []string{repo})
	if err != nil {
		t.Fatal(err)
	}
	replayed := make(chan int, 8)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/operations/") {
			handler.ServeHTTP(w, r)
			return
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, r)
		replayed <- recorder.Code
		w.WriteHeader(recorder.Code)
		switch len(replayed) {
		case 1:
			var receipt storage.Receipt
			if err := json.Unmarshal(recorder.Body.Bytes(), &receipt); err != nil {
				t.Errorf("decode Storage receipt: %v", err)
				return
			}
			receipt.TreeDigest = strings.Repeat("0", 64)
			_ = json.NewEncoder(w).Encode(receipt)
		case 2, 3:
		default:
			_, _ = w.Write(recorder.Body.Bytes())
		}
	}))
	defer server.Close()
	archive := HTTPArchive{Client: server.Client(), BaseURL: server.URL, Token: token, MaxObjectBytes: 1 << 20}
	if err = archive.EnsureRepo(ctx, repo); err != nil {
		t.Fatal(err)
	}
	bytes := []byte(`{"targets":[]}`)
	source := File{Path: "project.json", Object: objectOf(bytes)}
	if err = archive.Put(ctx, repo, source.Object, "", bytes); err != nil {
		t.Fatal(err)
	}
	var writes int
	var publishedCommit string
	publisher := SnapshotPublisher{Postgres: pg, Archive: archive,
		Write: func(ctx context.Context, tx *sql.Tx, _ uuid.UUID, project int64, got Result, commit *string) (*int64, error) {
			writes++
			if project != 2 || got.Source != source || commit == nil {
				t.Fatalf("unexpected publication: %d %+v %v", project, got, commit)
			}
			_, err := tx.ExecContext(ctx, `INSERT INTO mirror.projects (project_id,repo_id,status_since,first_seen_at,last_observed_at)
				VALUES ($1,$2,$3,$3,$3)`, project, repo, got.ObservedAt)
			if err != nil {
				return nil, err
			}
			if writes == 1 {
				return nil, &pq.Error{Code: "40001"}
			}
			publishedCommit = *commit
			return nil, nil
		},
	}
	result := Result{Status: model.CollectionResultComplete, RepoID: repo, Source: source, Files: []File{source},
		FilesComplete: true, ObservedAt: time.Now().UTC()}
	if err = publisher.Publish(ctx, run, 2, result); !errors.Is(err, errArchiveUnavailable) || writes != 0 {
		t.Fatalf("publish with lost receipt = %v, writes = %d", err, writes)
	}
	task, err := publisher.task(ctx, run, 2)
	if err != nil || task.status != model.CollectionResultCollecting || task.plan.OperationID == "" {
		t.Fatalf("durable task plan = %+v, %v", task, err)
	}
	original, err := snapshots.MainHead(ctx, repo)
	if err != nil || original == nil {
		t.Fatalf("Storage committed before the response was lost, head = %v, %v", original, err)
	}

	collector := Collector{Snapshots: &publisher, Archive: archive, MetadataTTL: time.Minute,
		State: func(context.Context, int64) (ProjectState, error) {
			return ProjectState{}, errors.New("recovery must bypass fresh collection")
		},
		PutThumbnail: func(context.Context, Object, []byte) error { return errors.New("unexpected thumbnail") },
	}
	release, err := pg.lockRound(ctx)
	if err != nil {
		t.Fatal(err)
	}
	lockedErr := collector.ResumeRound(ctx, pg, run, 1, 1, manifest)
	release()
	if lockedErr == nil {
		t.Fatal("resume acquired a held run lock")
	}
	if err := collector.ResumeRound(ctx, pg, run, 1, 1, []byte("wrong")); err == nil {
		t.Fatal("resume accepted a changed manifest")
	}
	if err := collector.ResumeRound(ctx, pg, run, 1, 1, manifest); err != nil {
		t.Fatal(err)
	}
	task, err = publisher.task(ctx, run, 2)
	if err != nil || task.status != model.CollectionResultComplete || task.plan.OperationID != "" ||
		writes != 2 || publishedCommit != *original {
		t.Fatalf("recovered task = %+v, writes = %d, commit = %q, err = %v", task, writes, publishedCommit, err)
	}
	var commits int
	if err := pg.DB.QueryRowContext(ctx, "SELECT count(*) FROM mirror.repository_commits WHERE repo_id=$1", repo).Scan(&commits); err != nil || commits != 1 {
		t.Fatalf("commit count = %d, err = %v", commits, err)
	}
	for _, want := range []int{201, 200, 200, 200, 200} {
		select {
		case got := <-replayed:
			if got != want {
				t.Fatalf("snapshot status = %d, want %d", got, want)
			}
		default:
			t.Fatalf("missing snapshot response, expected HTTP %d", want)
		}
	}
	if len(replayed) != 0 {
		t.Fatalf("unexpected extra snapshot responses = %d", len(replayed))
	}
}
