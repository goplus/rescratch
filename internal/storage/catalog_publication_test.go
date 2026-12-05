package storage

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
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
	"github.com/goplus/rescratch/api/catalog"
	"github.com/goplus/rescratch/model"
	"github.com/lib/pq"
)

const sampleProject int64 = 382035329

func sourcePublication() catalog.Publication {
	file := model.RepositoryFile{Path: "project.json", SHA256: strings.Repeat("a", 64), Size: 2}
	return catalog.Publication{ObservedAt: time.Now().UTC(), RepoID: scratchRepo(sampleProject), Result: "ok", Status: "complete",
		Metadata: &catalog.Metadata{ID: sampleProject, Public: new(true)}, Source: &catalog.Source{Format: "scratch3_json", RepositoryFile: file},
		Snapshot: &catalog.Snapshot{Kind: "replace", Files: []model.RepositoryFile{file}}}
}

func TestInvalidPublicationFacts(t *testing.T) {
	missing := catalog.Asset{MD5Ext: strings.Repeat("b", 32) + ".svg", Status: "missing"}
	for _, tc := range []struct {
		name   string
		change func(*catalog.Publication)
	}{
		{"missing observation time", func(p *catalog.Publication) { p.ObservedAt = time.Time{} }},
		{"wrong repository", func(p *catalog.Publication) { p.RepoID = "other" }},
		{"metadata for another project", func(p *catalog.Publication) { p.Metadata.ID++ }},
		{"unknown visibility", func(p *catalog.Publication) { p.Metadata.Public = nil }},
		{"negative metric", func(p *catalog.Publication) { p.Metrics = &catalog.Metrics{Views: new(int64(-1))} }},
		{"negative byte count", func(p *catalog.Publication) {
			p.RequestSummary = &catalog.RequestSummary{ResponseBytes: new(int64(-1))}
		}},
		{"gone with complete status", func(p *catalog.Publication) { p.Result = "gone" }},
		{"gone with source", func(p *catalog.Publication) { p.Result = "gone"; p.Status = "inaccessible" }},
		{"success without source", func(p *catalog.Publication) { p.Source = nil }},
		{"unknown format", func(p *catalog.Publication) { p.Source.Format = "zip" }},
		{"wrong source path", func(p *catalog.Publication) { p.Source.Path = "project.sb2" }},
		{"reuse with file list", func(p *catalog.Publication) { p.Snapshot.Kind = "reuse"; p.Snapshot.CommitID = "old" }},
		{"replace with commit ID", func(p *catalog.Publication) { p.Snapshot.CommitID = "old" }},
		{"duplicate file", func(p *catalog.Publication) { p.Snapshot.Files = append(p.Snapshot.Files, p.Source.RepositoryFile) }},
		{"unknown snapshot kind", func(p *catalog.Publication) { p.Snapshot.Kind = "merge" }},
		{"duplicate reference", func(p *catalog.Publication) { p.Assets = []catalog.Asset{missing, missing} }},
		{"available asset without object", func(p *catalog.Publication) { p.Assets = []catalog.Asset{missing}; p.Assets[0].Status = "ok" }},
		{"missing asset with object", func(p *catalog.Publication) {
			p.Assets = []catalog.Asset{missing}
			p.Assets[0].Object = &catalog.Object{}
		}},
		{"unknown asset status", func(p *catalog.Publication) { p.Assets = []catalog.Asset{missing}; p.Assets[0].Status = "pending" }},
		{"claimed complete with missing asset", func(p *catalog.Publication) { p.Assets = []catalog.Asset{missing} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := sourcePublication()
			tc.change(&p)
			if err := validatePublication(sampleProject, &p); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("expected invalid argument, got %v", err)
			}
		})
	}
}

func TestPublicationAttachmentsAndReplay(t *testing.T) {
	ctx := t.Context()
	db := newSnapshotTestDB(t)
	snapshots := NewSnapshots(db)
	objects, err := OpenLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	p := sourcePublication()
	if _, err = snapshots.CreateRepository(ctx, p.RepoID); err != nil {
		t.Fatal(err)
	}
	upload := func(data []byte) *catalog.Object {
		t.Helper()
		ref := &catalog.Object{SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Size: int64(len(data))}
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
		thumb, raw *catalog.Object
		want       error
	}{
		{"unknown thumbnail", &catalog.Object{SHA256: strings.Repeat("f", 64), Size: 1}, nil, ErrObjectRequired},
		{"incorrect object size", &catalog.Object{SHA256: thumbnail.SHA256, Size: thumbnail.Size + 1}, nil, ErrInvalidArgument},
		{"oversized reference", &catalog.Object{SHA256: thumbnail.SHA256, Size: 17 << 20}, nil, ErrInvalidArgument},
		{"not PNG", metadata, nil, ErrInvalidArgument},
		{"oversized dimensions", upload(imageBytes(481)), nil, ErrInvalidArgument},
		{"truncated PNG", upload(smallPNG[:len(smallPNG)-12]), nil, ErrInvalidArgument},
		{"unknown metadata field", thumbnail, badMeta, ErrInvalidArgument},
		{"wrong metadata project", nil, upload([]byte(`{"id":1,"public":true}`)), ErrInvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := p
			request.Thumbnail, request.RawMetadata = tc.thumb, tc.raw
			_, _, err := objects.publish(ctx, "sync", "attachments", sampleProject, request)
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
	p.Provenance = &catalog.Provenance{RunID: &run, TaskID: "task"}
	p.RequestSummary = &catalog.RequestSummary{RequestCount: new(int32(3))}
	first, created, err := objects.publish(ctx, "sync", "attachments", sampleProject, p)
	if err != nil || !created || first.ObservationID == nil {
		t.Fatalf("first publication: %+v %v", first, err)
	}
	state, err := snapshots.ProjectState(ctx, sampleProject)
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
	again, created, err := objects.publish(ctx, "sync", "attachments", sampleProject, p)
	if err != nil || created || !reflect.DeepEqual(first, again) {
		t.Fatalf("replay: %+v %v", again, err)
	}
	p.RawMetadata = badMeta
	if _, _, err = objects.publish(ctx, "sync", "attachments", sampleProject, p); !errors.Is(err, errPublicationMismatch) {
		t.Fatalf("changed replay: %v", err)
	}
}

func TestNonSourcePublicationRetries(t *testing.T) {
	db := newSnapshotTestDB(t)
	objects := &Objects{snapshots: NewSnapshots(db)}
	ctx := t.Context()
	p := catalog.Publication{RepoID: scratchRepo(sampleProject), ObservedAt: time.Now().UTC(), Result: "gone", Status: "inaccessible"}
	receipt, created, err := objects.publish(ctx, "sync", "gone", sampleProject, p)
	if err != nil || !created || receipt.ObservationID != nil || receipt.SourceObservedAt != nil {
		t.Fatalf("unknown gone project: %+v %v", receipt, err)
	}
	state, err := objects.snapshots.ProjectState(ctx, sampleProject)
	if err != nil || state.Exists {
		t.Fatalf("unexpected project: %+v %v", state, err)
	}
	p.Metadata = &catalog.Metadata{ID: sampleProject, Public: new(true)}
	p.Result = "error"
	p.Status = "failed"
	p.ErrorCode = "PROJECT_FILE_UNAVAILABLE"
	type result struct {
		receipt catalog.Receipt
		created bool
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			r, created, err := objects.publish(ctx, "sync", "metadata", sampleProject, p)
			results <- result{r, created, err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.created == b.created || !reflect.DeepEqual(a.receipt, b.receipt) || a.receipt.ObservationID == nil || a.receipt.VersionID != nil {
		t.Fatalf("concurrent retries: %+v / %+v", a, b)
	}
	p.Metadata = nil
	p.ObservedAt = p.ObservedAt.Add(time.Second)
	for _, tc := range []struct{ result, status, projectStatus string }{{"error", "failed", "error"}, {"gone", "inaccessible", "gone"}} {
		p.Result = model.ObservationResult(tc.result)
		p.Status = model.CollectionResultStatus(tc.status)
		r, _, err := objects.publish(ctx, "sync", "known-"+tc.result, sampleProject, p)
		if err != nil || r.ObservationID == nil || r.SourceObservedAt != nil || r.CommitID != nil {
			t.Fatalf("known %s: %+v %v", tc.result, r, err)
		}
		state, err = objects.snapshots.ProjectState(ctx, sampleProject)
		if err != nil || !state.Exists || state.Status == nil || *state.Status != tc.projectStatus || state.Current != nil {
			t.Fatalf("project state: %+v %v", state, err)
		}
	}
}

func TestPublicationRollbackAtCatalogWrites(t *testing.T) {
	ctx := t.Context()
	db := newSnapshotTestDB(t)
	snapshots := NewSnapshots(db)
	objects, err := OpenLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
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
	p.Assets = []catalog.Asset{{MD5Ext: strings.Repeat("1", 32) + ".svg", Status: "missing"}}
	p.Status = "partial"
	p.Metrics = &catalog.Metrics{Views: new(int64(0))}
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
			_, created, err := objects.publish(ctx, "sync", "retry", sampleProject, p)
			var constraint *pq.Error
			if created || !errors.As(err, &constraint) || constraint.Constraint != "test_reject" {
				t.Fatalf("expected injected failure, got %v", err)
			}
			var remaining int
			err = db.QueryRow(`SELECT (SELECT count(*) FROM mirror.projects)+(SELECT count(*) FROM mirror.repository_commits)+(SELECT count(*) FROM mirror.repositories WHERE main_commit_id IS NOT NULL)+(SELECT count(*) FROM mirror.assets)+(SELECT count(*) FROM mirror.catalog_publication_operations)`).Scan(&remaining)
			if err != nil || remaining != 0 {
				t.Fatalf("partial publication: count=%d err=%v", remaining, err)
			}
		})
	}
	r, created, err := objects.publish(ctx, "sync", "retry", sampleProject, p)
	if err != nil || !created || r.CommitID == nil || r.ObservationID == nil || len(r.MissingAssets) != 1 {
		t.Fatalf("retry: %+v %v", r, err)
	}
}

func TestPublishWithVerifiedLegacyAsset(t *testing.T) {
	ctx := t.Context()
	db := newSnapshotTestDB(t)
	snapshots := NewSnapshots(db)
	dir := t.TempDir()
	objects, err := OpenLocalObjects(snapshots, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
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
	ref := catalog.Asset{MD5Ext: md + ".svg", Status: "ok", Object: &catalog.Object{SHA256: sha, Size: int64(len(raw))}}
	p.Assets = []catalog.Asset{ref}
	p.Snapshot.Files = append(p.Snapshot.Files, model.RepositoryFile{Path: ref.MD5Ext, SHA256: sha, Size: ref.Size})
	queries := []ObjectQuery{{Algorithm: model.HashAlgorithmMD5, Digest: md}}
	check, err := objects.Check(ctx, p.RepoID, queries, nil)
	if err != nil || len(check.Available) != 1 || check.Available[0].SHA256 != sha || check.Available[0].Size != ref.Size {
		t.Fatalf("legacy MD5 lookup: %+v, %v", check, err)
	}
	wrong := strings.Repeat("a", 32) + ".svg"
	p.Assets[0].MD5Ext = wrong
	p.Snapshot.Files[1].Path = wrong
	if _, _, err = objects.publish(ctx, "sync", "upgrade", sampleProject, p); !errors.Is(err, ErrObjectRequired) {
		t.Fatalf("wrong legacy MD5 accepted: %v", err)
	}
	p.Assets[0].MD5Ext = ref.MD5Ext
	p.Snapshot.Files = []model.RepositoryFile{p.Source.RepositoryFile, {Path: ref.MD5Ext, SHA256: sha, Size: ref.Size}}
	receipt, created, err := objects.publish(ctx, "sync", "upgrade", sampleProject, p)
	if err != nil || !created || receipt.FilesComplete == nil || !*receipt.FilesComplete {
		t.Fatalf("publication with legacy digest: %+v, %v", receipt, err)
	}
}
