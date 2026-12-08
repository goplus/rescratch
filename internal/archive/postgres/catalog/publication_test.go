package catalog

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/png"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/lib/pq"
)

const sampleProject int64 = 382035329

func sourcePublication() archiveapi.Publication {
	file := archiveapi.RepositoryFile{Path: "project.json", SHA256: strings.Repeat("a", 64), Size: 2}
	return archiveapi.Publication{ObservedAt: time.Now().UTC(), RepoID: RepoID(sampleProject), Result: "ok", Status: "complete",
		Metadata: &archiveapi.Metadata{ID: sampleProject, Public: new(true)}, Source: &archiveapi.Source{Format: "scratch3_json", RepositoryFile: file},
		Snapshot: &archiveapi.Snapshot{Kind: "replace", Files: []archiveapi.RepositoryFile{file}}}
}

func TestInvalidPublicationFacts(t *testing.T) {
	missing := archiveapi.Asset{MD5Ext: strings.Repeat("b", 32) + ".svg", Status: "missing"}
	for _, tc := range []struct {
		name   string
		change func(*archiveapi.Publication)
	}{
		{"missing observation time", func(p *archiveapi.Publication) { p.ObservedAt = time.Time{} }},
		{"wrong repository", func(p *archiveapi.Publication) { p.RepoID = "other" }},
		{"metadata for another project", func(p *archiveapi.Publication) { p.Metadata.ID++ }},
		{"unknown visibility", func(p *archiveapi.Publication) { p.Metadata.Public = nil }},
		{"negative metric", func(p *archiveapi.Publication) { p.Metrics = &archiveapi.Metrics{Views: new(int64(-1))} }},
		{"negative byte count", func(p *archiveapi.Publication) {
			p.RequestSummary = &archiveapi.RequestSummary{ResponseBytes: new(int64(-1))}
		}},
		{"gone with complete status", func(p *archiveapi.Publication) { p.Result = "gone" }},
		{"gone with source", func(p *archiveapi.Publication) { p.Result = "gone"; p.Status = "inaccessible" }},
		{"success without source", func(p *archiveapi.Publication) { p.Source = nil }},
		{"unknown format", func(p *archiveapi.Publication) { p.Source.Format = "zip" }},
		{"wrong source path", func(p *archiveapi.Publication) { p.Source.Path = "project.sb2" }},
		{"reuse with file list", func(p *archiveapi.Publication) { p.Snapshot.Kind = "reuse"; p.Snapshot.CommitID = "old" }},
		{"replace with commit ID", func(p *archiveapi.Publication) { p.Snapshot.CommitID = "old" }},
		{"duplicate file", func(p *archiveapi.Publication) { p.Snapshot.Files = append(p.Snapshot.Files, p.Source.RepositoryFile) }},
		{"unknown snapshot kind", func(p *archiveapi.Publication) { p.Snapshot.Kind = "merge" }},
		{"duplicate reference", func(p *archiveapi.Publication) { p.Assets = []archiveapi.Asset{missing, missing} }},
		{"available asset without object", func(p *archiveapi.Publication) { p.Assets = []archiveapi.Asset{missing}; p.Assets[0].Status = "ok" }},
		{"missing asset with object", func(p *archiveapi.Publication) {
			p.Assets = []archiveapi.Asset{missing}
			p.Assets[0].Object = &archiveapi.Object{}
		}},
		{"unknown asset status", func(p *archiveapi.Publication) {
			p.Assets = []archiveapi.Asset{missing}
			p.Assets[0].Status = "pending"
		}},
		{"claimed complete with missing asset", func(p *archiveapi.Publication) { p.Assets = []archiveapi.Asset{missing} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := sourcePublication()
			tc.change(&p)
			if err := validatePublication(sampleProject, &p); !errors.Is(err, storage.ErrInvalidArgument) {
				t.Fatalf("expected invalid argument, got %v", err)
			}
		})
	}
}

// 回执按对外 JSON 比较，检查可选字段和实际时刻，忽略 Go 时间对象内部的时区名称。
func sameReceipt(t *testing.T, a, b archiveapi.Receipt) bool {
	t.Helper()
	first, err := json.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	second, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	return bytes.Equal(first, second)
}

func TestPublicationAttachmentsAndReplay(t *testing.T) {
	for _, zone := range []string{"UTC", "Etc/UTC"} {
		t.Run(zone, func(t *testing.T) {
			db := testpostgres.New(t, "../../../../migrations")
			db.SetMaxOpenConns(1)
			if _, err := db.ExecContext(t.Context(), "SELECT set_config('TimeZone',$1,false)", zone); err != nil {
				t.Fatal(err)
			}
			testPublicationAttachmentsAndReplay(t, db)
		})
	}
}

func testPublicationAttachmentsAndReplay(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := t.Context()
	snapshots := storage.NewSnapshots(db)
	objects, err := openLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	service := New(db, objects)
	p := sourcePublication()
	if _, err = snapshots.CreateRepository(ctx, p.RepoID); err != nil {
		t.Fatal(err)
	}
	upload := func(data []byte) *archiveapi.Object {
		t.Helper()
		ref := &archiveapi.Object{SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Size: int64(len(data))}
		if _, err := objects.Upload(ctx, p.RepoID, ref.SHA256, "", ref.Size, bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		return ref
	}
	src := upload([]byte("{}"))
	p.Source.SHA256 = src.SHA256
	p.Snapshot.Files[0] = p.Source.RepositoryFile
	imageBytes := func(width int) []byte {
		t.Helper()
		var buf bytes.Buffer
		if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, width, 1))); err != nil {
			t.Fatal(err)
		}
		return buf.Bytes()
	}
	smallPNG := imageBytes(1)
	thumbnail := upload(smallPNG)
	metadata := upload([]byte(fmt.Sprintf(`{"id":%d,"public":true,"stats":{"views":0}}`, sampleProject)))
	badMeta := upload([]byte(fmt.Sprintf(`{"id":%d,"public":true,"unexpected":"extra"}`, sampleProject)))
	for _, tc := range []struct {
		name       string
		thumb, raw *archiveapi.Object
		want       error
	}{
		{"unknown thumbnail", &archiveapi.Object{SHA256: strings.Repeat("f", 64), Size: 1}, nil, storage.ErrObjectRequired},
		{"incorrect object size", &archiveapi.Object{SHA256: thumbnail.SHA256, Size: thumbnail.Size + 1}, nil, storage.ErrInvalidArgument},
		{"oversized reference", &archiveapi.Object{SHA256: thumbnail.SHA256, Size: 17 << 20}, nil, storage.ErrInvalidArgument},
		{"not PNG", metadata, nil, storage.ErrInvalidArgument},
		{"oversized dimensions", upload(imageBytes(481)), nil, storage.ErrInvalidArgument},
		{"truncated PNG", upload(smallPNG[:len(smallPNG)-12]), nil, storage.ErrInvalidArgument},
		{"unknown metadata field", thumbnail, badMeta, storage.ErrInvalidArgument},
		{"wrong metadata project", nil, upload([]byte(`{"id":1,"public":true}`)), storage.ErrInvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := p
			request.Thumbnail, request.RawMetadata = tc.thumb, tc.raw
			_, _, err := service.Publish(ctx, "sync", "attachments", sampleProject, request)
			if !errors.Is(err, tc.want) {
				t.Fatalf("want %v, got %v", tc.want, err)
			}
			if _, _, _, err = publicationReceipt(ctx, db, "sync", "attachments"); !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("receipt after rejection: %v", err)
			}
		})
	}
	p.Thumbnail, p.RawMetadata = thumbnail, metadata
	run := uuid.New()
	p.Provenance = &archiveapi.Provenance{RunID: &run, TaskID: "task"}
	p.RequestSummary = &archiveapi.RequestSummary{RequestCount: new(int32(3))}
	first, created, err := service.Publish(ctx, "sync", "attachments", sampleProject, p)
	if err != nil || !created || first.ObservationID == nil {
		t.Fatalf("first publication: %+v %v", first, err)
	}
	state, err := service.ProjectState(ctx, sampleProject)
	if err != nil || !reflect.DeepEqual(state.Thumbnail, thumbnail) || !reflect.DeepEqual(state.RawMetadata, metadata) {
		t.Fatalf("attachment state: %+v %v", state, err)
	}
	var savedRun uuid.UUID
	var task string
	var requests int
	err = db.QueryRow(`SELECT op.source_run_id,op.source_task_id,o.request_count FROM mirror.catalog_publication_operations op JOIN mirror.observations o USING(observation_id) WHERE op.publication_id='attachments'`).Scan(&savedRun, &task, &requests)
	if err != nil || savedRun != run || task != "task" || requests != 3 {
		t.Fatalf("provenance: %v %s %d %v", savedRun, task, requests, err)
	}
	again, created, err := service.Publish(ctx, "sync", "attachments", sampleProject, p)
	if err != nil || created || !sameReceipt(t, first, again) {
		t.Fatalf("replay: %+v %v", again, err)
	}
	p.RawMetadata = badMeta
	if _, _, err = service.Publish(ctx, "sync", "attachments", sampleProject, p); !errors.Is(err, ErrPublicationMismatch) {
		t.Fatalf("changed replay: %v", err)
	}
	p.RawMetadata = metadata
	p.Thumbnail = nil
	p.Status, p.ErrorCode = "failed", "THUMBNAIL_UNAVAILABLE"
	p.Snapshot = &archiveapi.Snapshot{Kind: "reuse", CommitID: *first.CommitID}
	originalTime := p.ObservedAt
	other := upload([]byte(fmt.Sprintf(`{"id":%d,"public":true,"title":"changed"}`, sampleProject)))
	for _, entry := range []struct {
		key   string
		hours int
		raw   *archiveapi.Object
	}{
		{"later", 48, metadata}, {"between", 24, other}, {"same-time", 48, other},
	} {
		p.RawMetadata = entry.raw
		p.ObservedAt = originalTime.Add(time.Duration(entry.hours) * time.Hour)
		r, _, err := service.Publish(ctx, "sync", entry.key, sampleProject, p)
		if err != nil {
			t.Fatal(err)
		}
		var digest string
		if err := db.QueryRow(`SELECT metadata_hash FROM mirror.raw_metadata_snapshots WHERE source_observation_id=$1`, r.ObservationID).Scan(&digest); err != nil || digest != entry.raw.SHA256 {
			t.Fatalf("%s snapshot = %s, %v", entry.key, digest, err)
		}
	}
	var cover int64
	if err := db.QueryRow(`SELECT thumbnail_blob_id FROM mirror.project_attribute_history WHERE project_id=$1 AND valid_to IS NULL`, sampleProject).Scan(&cover); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE mirror.blobs SET storage_encoding='zstd' WHERE blob_id=$1`, cover); err != nil {
		t.Fatal(err)
	}
	state, err = service.ProjectState(ctx, sampleProject)
	if err != nil || state.Thumbnail != nil {
		t.Fatalf("unreadable thumbnail returned: %+v, %v", state.Thumbnail, err)
	}

}

func TestNonSourcePublicationRetries(t *testing.T) {
	db := testpostgres.New(t, "../../../../migrations")
	objects, err := openLocalObjects(storage.NewSnapshots(db), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	service := New(db, objects)
	ctx := t.Context()
	p := archiveapi.Publication{RepoID: RepoID(sampleProject), ObservedAt: time.Now().UTC(), Result: "gone", Status: "inaccessible"}
	receipt, created, err := service.Publish(ctx, "sync", "gone", sampleProject, p)
	if err != nil || !created || receipt.ObservationID != nil || receipt.SourceObservedAt != nil {
		t.Fatalf("unknown gone project: %+v %v", receipt, err)
	}
	state, err := service.ProjectState(ctx, sampleProject)
	if err != nil || state.Exists {
		t.Fatalf("unexpected project: %+v %v", state, err)
	}
	p.Result = "error"
	p.Status = "failed"
	p.ErrorCode = "PUBLIC_STATUS_UNCONFIRMED"
	receipt, created, err = service.Publish(ctx, "sync", "unknown-error", sampleProject, p)
	if err != nil || !created || receipt.ObservationID != nil || receipt.Status != p.Status {
		t.Fatalf("unknown project without metadata: %+v %v", receipt, err)
	}
	p.Metadata = &archiveapi.Metadata{ID: sampleProject, Public: new(true)}
	p.ErrorCode = "PROJECT_FILE_UNAVAILABLE"
	type result struct {
		receipt archiveapi.Receipt
		created bool
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			r, created, err := service.Publish(ctx, "sync", "metadata", sampleProject, p)
			results <- result{r, created, err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.created == b.created || !sameReceipt(t, a.receipt, b.receipt) || a.receipt.ObservationID == nil || a.receipt.VersionID != nil {
		t.Fatalf("concurrent retries: %+v / %+v", a, b)
	}
	p.Metadata = nil
	p.ObservedAt = p.ObservedAt.Add(time.Second)
	for _, tc := range []struct{ result, status, projectStatus string }{{"error", "failed", "error"}, {"gone", "inaccessible", "gone"}} {
		p.Result = archivebase.ObservationResult(tc.result)
		p.Status = archiveapi.CollectionResultStatus(tc.status)
		r, _, err := service.Publish(ctx, "sync", "known-"+tc.result, sampleProject, p)
		if err != nil || r.ObservationID == nil || r.SourceObservedAt != nil || r.CommitID != nil {
			t.Fatalf("known %s: %+v %v", tc.result, r, err)
		}
		state, err = service.ProjectState(ctx, sampleProject)
		if err != nil || !state.Exists || state.Status == nil || *state.Status != tc.projectStatus || state.Current != nil {
			t.Fatalf("project state: %+v %v", state, err)
		}
	}
}

func TestPublicationRollbackAtCatalogWrites(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../../migrations")
	snapshots := storage.NewSnapshots(db)
	objects, err := openLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	service := New(db, objects)
	p := sourcePublication()
	if _, err = snapshots.CreateRepository(ctx, p.RepoID); err != nil {
		t.Fatal(err)
	}
	source := []byte("{}")
	p.Source.SHA256 = fmt.Sprintf("%x", sha256.Sum256(source))
	p.Snapshot.Files[0] = p.Source.RepositoryFile
	if _, err = objects.Upload(ctx, p.RepoID, p.Source.SHA256, "", p.Source.Size, bytes.NewReader(source)); err != nil {
		t.Fatal(err)
	}
	p.Assets = []archiveapi.Asset{{MD5Ext: strings.Repeat("1", 32) + ".svg", Status: "missing"}}
	p.Status = "partial"
	p.Metrics = &archiveapi.Metrics{Views: new(int64(0))}
	// Interrupt separate stages after earlier writes succeeded. Every retry uses the same request.
	for _, table := range []string{"project_versions", "project_version_assets", "observations", "version_history", "project_metric_history"} {
		t.Run(table, func(t *testing.T) {
			if _, err := db.Exec("ALTER TABLE mirror." + table + " ADD CONSTRAINT test_reject CHECK (false)"); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if _, err := db.Exec("ALTER TABLE mirror." + table + " DROP CONSTRAINT test_reject"); err != nil {
					t.Error(err)
				}
			})
			_, created, err := service.Publish(ctx, "sync", "retry", sampleProject, p)
			var constraint *pq.Error
			if created || !errors.As(err, &constraint) || constraint.Constraint != "test_reject" {
				t.Fatalf("expected injected failure, got %v", err)
			}
			var remaining int
			err = db.QueryRow(`SELECT
                (SELECT count(*) FROM mirror.projects) +
                (SELECT count(*) FROM mirror.repository_commits) +
                (SELECT count(*) FROM mirror.repositories WHERE main_commit_id IS NOT NULL) +
                (SELECT count(*) FROM mirror.assets) +
                (SELECT count(*) FROM mirror.project_versions) +
                (SELECT count(*) FROM mirror.project_version_assets) +
                (SELECT count(*) FROM mirror.observations) +
                (SELECT count(*) FROM mirror.version_history) +
                (SELECT count(*) FROM mirror.project_attribute_history) +
                (SELECT count(*) FROM mirror.project_metric_history) +
                (SELECT count(*) FROM mirror.catalog_publication_operations)`).Scan(&remaining)
			if err != nil || remaining != 0 {
				t.Fatalf("partial publication: count=%d err=%v", remaining, err)
			}
		})
	}
	r, created, err := service.Publish(ctx, "sync", "retry", sampleProject, p)
	if err != nil || !created || r.CommitID == nil || r.ObservationID == nil || len(r.MissingAssets) != 1 {
		t.Fatalf("retry: %+v %v", r, err)
	}
}

func TestPublishWithVerifiedLegacyAsset(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../../migrations")
	snapshots := storage.NewSnapshots(db)
	dir := t.TempDir()
	objects, err := openLocalObjects(snapshots, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	service := New(db, objects)
	p := sourcePublication()
	if _, err = snapshots.CreateRepository(ctx, p.RepoID); err != nil {
		t.Fatal(err)
	}
	source := []byte("{}")
	p.Source.SHA256 = fmt.Sprintf("%x", sha256.Sum256(source))
	p.Snapshot.Files[0] = p.Source.RepositoryFile
	if _, err = objects.Upload(ctx, p.RepoID, p.Source.SHA256, "", p.Source.Size, bytes.NewReader(source)); err != nil {
		t.Fatal(err)
	}
	raw := []byte("<svg/>")
	md := fmt.Sprintf("%x", md5.Sum(raw))
	sha := fmt.Sprintf("%x", sha256.Sum256(raw))
	key := "asset/" + md[:2] + "/" + md
	if err = os.MkdirAll(filepath.Join(dir, "asset", md[:2]), 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, key), raw, 0600); err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`WITH old AS (INSERT INTO mirror.blobs(blob_kind,hash_algorithm,content_hash,byte_size,object_key,first_seen_at,last_seen_at) VALUES ('asset','md5',$1,$2,$3,now(),now()) RETURNING blob_id)
 INSERT INTO mirror.repository_objects(repo_id,sha256,blob_id) SELECT $4,$5,blob_id FROM old`, md, len(raw), key, p.RepoID, sha)
	if err != nil {
		t.Fatal(err)
	}
	ref := archiveapi.Asset{MD5Ext: md + ".svg", Status: "ok", Object: &archiveapi.Object{SHA256: sha, Size: int64(len(raw))}}
	p.Assets = []archiveapi.Asset{ref}
	p.Snapshot.Files = append(p.Snapshot.Files, archiveapi.RepositoryFile{Path: ref.MD5Ext, SHA256: sha, Size: ref.Size})
	queries := []storage.ObjectQuery{{Algorithm: archivebase.HashAlgorithmMD5, Digest: md}}
	check, err := objects.Check(ctx, p.RepoID, queries, nil)
	if err != nil || len(check.Available) != 1 || check.Available[0].SHA256 != sha || check.Available[0].Size != ref.Size {
		t.Fatalf("legacy MD5 lookup: %+v, %v", check, err)
	}
	wrong := strings.Repeat("a", 32) + ".svg"
	p.Assets[0].MD5Ext = wrong
	p.Snapshot.Files[1].Path = wrong
	if _, _, err = service.Publish(ctx, "sync", "upgrade", sampleProject, p); !errors.Is(err, storage.ErrObjectRequired) {
		t.Fatalf("wrong legacy MD5 accepted: %v", err)
	}
	p.Assets[0].MD5Ext = ref.MD5Ext
	p.Snapshot.Files = []archiveapi.RepositoryFile{p.Source.RepositoryFile, {Path: ref.MD5Ext, SHA256: sha, Size: ref.Size}}
	receipt, created, err := service.Publish(ctx, "sync", "upgrade", sampleProject, p)
	if err != nil || !created || receipt.FilesComplete == nil || !*receipt.FilesComplete {
		t.Fatalf("publication with legacy digest: %+v, %v", receipt, err)
	}
	const target = "scratch-42"
	if _, err := snapshots.CreateRepository(ctx, target); err != nil {
		t.Fatal(err)
	}
	if _, err := objects.Upload(ctx, target, sha, "", ref.Size, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	check, err = objects.Check(ctx, target, queries, []string{p.RepoID})
	if err != nil || len(check.Missing) != 1 {
		t.Fatalf("unchecked target MD5: %+v, %v", check, err)
	}
	if _, err := objects.Upload(ctx, target, sha, md, ref.Size, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	check, err = objects.Check(ctx, target, queries, []string{p.RepoID})
	if err != nil || len(check.Available) != 1 {
		t.Fatalf("verified target MD5: %+v, %v", check, err)
	}

}

func TestLatePartialObservationUpdatesVersionFirstSeen(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../../migrations")
	snapshots := storage.NewSnapshots(db)
	objects, err := openLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	service := New(db, objects)

	p := sourcePublication()
	p.ObservedAt = time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	if _, err := snapshots.CreateRepository(ctx, p.RepoID); err != nil {
		t.Fatal(err)
	}
	upload := func(data, md5Digest string) *archiveapi.Object {
		t.Helper()
		ref := &archiveapi.Object{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), Size: int64(len(data))}
		if _, err := objects.Upload(ctx, p.RepoID, ref.SHA256, md5Digest, ref.Size, strings.NewReader(data)); err != nil {
			t.Fatal(err)
		}
		return ref
	}
	p.Source.SHA256 = upload("{}", "").SHA256
	const assetData = "<svg/>"
	md := fmt.Sprintf("%x", md5.Sum([]byte(assetData)))
	asset := archiveapi.Asset{MD5Ext: md + ".svg", Status: "ok", Object: upload(assetData, md)}
	p.Assets = []archiveapi.Asset{asset}
	p.Snapshot.Files = []archiveapi.RepositoryFile{p.Source.RepositoryFile, {Path: asset.MD5Ext, SHA256: asset.SHA256, Size: asset.Size}}
	full, _, err := service.Publish(ctx, "sync", "complete", sampleProject, p)
	if err != nil || full.CommitID == nil {
		t.Fatalf("complete publication: %+v, %v", full, err)
	}

	p.ObservedAt = p.ObservedAt.AddDate(0, 0, -1)
	p.Status = "partial"
	p.Assets = []archiveapi.Asset{{MD5Ext: asset.MD5Ext, Status: "missing"}}
	p.Snapshot = &archiveapi.Snapshot{Kind: "replace", ExpectedHead: full.CommitID, Files: []archiveapi.RepositoryFile{p.Source.RepositoryFile}}
	partial, _, err := service.Publish(ctx, "sync", "earlier", sampleProject, p)
	if err != nil || partial.HistoryID == nil || partial.FilesComplete == nil || *partial.FilesComplete {
		t.Fatalf("earlier partial publication: %+v, %v", partial, err)
	}
	var firstSeen, historyAt time.Time
	var commit string
	var complete bool
	var missing int
	err = db.QueryRowContext(ctx, `SELECT v.first_seen_at, h.observed_at, v.commit_id, v.complete, v.missing_asset_count
FROM mirror.project_versions v JOIN mirror.version_history h USING (project_id, version_id)
WHERE v.project_id=$1 AND v.version_id=$2 AND h.history_id=$3`, sampleProject, p.Source.SHA256, *partial.HistoryID).
		Scan(&firstSeen, &historyAt, &commit, &complete, &missing)
	if err != nil {
		t.Fatal(err)
	}
	if !firstSeen.Equal(p.ObservedAt) || !historyAt.Equal(firstSeen) {
		t.Errorf("version first seen %v, history %v, want %v", firstSeen, historyAt, p.ObservedAt)
	}
	if commit != *full.CommitID || !complete || missing != 0 {
		t.Errorf("version snapshot %s, complete=%t, missing=%d; want complete snapshot %s", commit, complete, missing, *full.CommitID)
	}
}

func TestWriteObservationRequiresTransaction(t *testing.T) {
	err := New(nil, nil).writeObservation(t.Context(), 1, "sync", "key", archiveapi.Publication{}, &archiveapi.Receipt{})
	if err == nil {
		t.Fatal("unscoped observation write succeeded")
	}
}

func openLocalObjects(snapshots *storage.Snapshots, dir string) (*storage.Objects, error) {
	backend, err := blob.OpenLocal(dir)
	if err != nil {
		return nil, err
	}
	return storage.NewObjects(snapshots, backend), nil
}

func TestExecuteValidatesEncodedPublication(t *testing.T) {
	service := New(nil, nil)
	p := sourcePublication()
	body, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	pub := archive.Publication{ProjectID: sampleProject, Body: body, Digest: "wrong"}
	if _, _, err = service.Execute(t.Context(), pub); !errors.Is(err, ErrPublicationMismatch) {
		t.Fatalf("digest mismatch: %v", err)
	}
	p.RepoID = "other"
	pub.Body, err = json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	pub.Digest = fmt.Sprintf("%x", sha256.Sum256(pub.Body))
	if _, _, err = service.Execute(t.Context(), pub); !errors.Is(err, storage.ErrInvalidArgument) {
		t.Fatalf("invalid publication: %v", err)
	}
}
