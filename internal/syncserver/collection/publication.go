package collection

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/catalog"
	"github.com/goplus/rescratch/model"
)

func (s *Worker) state(ctx context.Context, id int64) (ProjectState, error) {
	v, err := s.catalog.State(ctx, id)
	if err != nil {
		return ProjectState{}, err
	}
	state := ProjectState{Exists: v.Exists, RepoID: v.RepoID, Head: v.Head, ThumbnailModified: v.ThumbnailModified}
	if v.Thumbnail != nil {
		state.Thumbnail = Object(*v.Thumbnail)
	}
	if c := v.Current; c != nil {
		state.Source = File{Path: c.Source.Path, Object: Object{SHA256: c.Source.SHA256, Size: c.Source.Size}}
		state.CommitID, state.VerifiedModified, state.Format = c.CommitID, c.Modified, c.Source.Format
		for _, a := range c.Assets {
			state.Assets = append(state.Assets, a.MD5Ext)
		}
		for _, f := range c.Files {
			state.Files = append(state.Files, File{Path: f.Path, Object: Object{SHA256: f.SHA256, Size: f.Size}})
		}
	}
	var pending model.PendingSourceRetry
	err = s.pg.DB.QueryRowContext(ctx, `SELECT project_id,repo_id,source_sha256,observed_at,modified FROM sync.pending_source_retries WHERE project_id=$1`, id).
		Scan(&pending.ProjectID, &pending.RepoID, &pending.SourceSHA256, &pending.ObservedAt, &pending.Modified)
	if err == nil {
		state.Pending = &pending
	} else if !errors.Is(err, sql.ErrNoRows) {
		return state, err
	}
	return state, nil
}

func (s *Worker) publish(ctx context.Context, run uuid.UUID, id int64, result Result) error {
	p := catalog.Publication{RepoID: result.RepoID, ObservedAt: result.ObservedAt, Status: result.Status, Result: "error", ErrorCode: result.ErrorCode,
		Provenance: &catalog.Provenance{RunID: &run, TaskID: strconv.FormatInt(id, 10)}}
	if result.Status == "inaccessible" {
		p.Result = "gone"
	}
	if len(result.Metadata) > 0 {
		var m metadataSnapshot
		if err := json.Unmarshal(result.Metadata, &m); err != nil {
			return err
		}
		p.Metadata = &m.Metadata
		p.Metrics = &m.Stats
		data := result.Metadata
		raw := objectOf(data)
		if err := s.archive.EnsureRepo(ctx, p.RepoID); err != nil {
			return err
		}
		stored, found, err := s.archive.Check(ctx, p.RepoID, "sha256", raw.SHA256)
		if err != nil {
			return err
		}
		if !found || stored != raw {
			if err := s.archive.Put(ctx, p.RepoID, raw, "", data); err != nil {
				return err
			}
		}
		p.RawMetadata = &catalog.Object{SHA256: raw.SHA256, Size: raw.Size}
	}
	if result.Thumbnail.SHA256 != "" {
		thumb := catalog.Object(result.Thumbnail)
		p.Thumbnail = &thumb
	}
	if result.Status == "complete" || result.Status == "partial" || (result.ErrorCode == "THUMBNAIL_UNAVAILABLE" && result.Source.SHA256 != "") {
		p.Result = "ok"
		p.Source = &catalog.Source{RepositoryFile: model.RepositoryFile{Path: result.Source.Path, SHA256: result.Source.SHA256, Size: result.Source.Size}, Format: result.Format}
		snapshot := &catalog.Snapshot{Kind: "replace", ExpectedHead: result.Head}
		objects := map[string]catalog.Object{}
		for _, f := range result.Files {
			snapshot.Files = append(snapshot.Files, model.RepositoryFile{Path: f.Path, SHA256: f.SHA256, Size: f.Size})
			objects[f.Path] = catalog.Object(f.Object)
		}
		if result.ReuseSnapshot {
			snapshot = &catalog.Snapshot{Kind: "reuse", CommitID: result.CommitID}
		}
		p.Snapshot = snapshot
		reasons := map[string]model.MissingAssetReason{}
		for _, m := range result.Missing {
			reasons[m.MD5Ext] = m.Reason
		}
		for _, name := range result.Assets {
			a := catalog.Asset{MD5Ext: name}
			if obj, ok := objects[name]; ok {
				a.Status = "ok"
				a.Object = &obj
			} else {
				a.Status = model.VersionAssetStatus(reasons[name])
			}
			p.Assets = append(p.Assets, a)
		}
	}
	var summary catalog.RequestSummary
	err := s.pg.DB.QueryRowContext(ctx, `SELECT count(*),sum(response_bytes),sum(duration_ms) FROM sync.request_attempts WHERE run_id=$1 AND project_id=$2`, run, id).Scan(&summary.RequestCount, &summary.ResponseBytes, &summary.DurationMS)
	if err != nil {
		return err
	}
	p.RequestSummary = &summary
	body, err := marshalPublication(p)
	if err != nil {
		return err
	}
	// Save local settlement facts separately from the immutable request sent to Git Server.
	settle, err := json.Marshal(settlement{Missing: result.Missing, KeepSource: result.KeepPendingSource, Source: result.Source.SHA256, Modified: result.Modified, ObservedAt: result.ObservedAt, ErrorCode: result.ErrorCode})
	if err != nil {
		return err
	}
	key := uuid.NewString()
	digest := fmt.Sprintf("%x", sha256.Sum256(body))
	tx, err := s.pg.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO sync.sync_commit_plans(run_id,project_id,repo_id,operation_id,request,publication,publication_id,request_sha256,phase)
 VALUES($1,$2,$3,$4,$5,$6,$4,$7,'publishing') ON CONFLICT(run_id,project_id) DO NOTHING`, run, id, p.RepoID, key, string(body), string(settle), digest)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE sync.collection_run_results SET phase='publishing' WHERE run_id=$1 AND project_id=$2 AND status='collecting'`, run, id)
	if err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	return s.replay(ctx, run, id)
}

func marshalPublication(p catalog.Publication) ([]byte, error) {
	if p.Snapshot == nil || p.Snapshot.Kind != "replace" {
		return json.Marshal(p)
	}
	// A null expectedHead explicitly asserts that a new repository has no main head.
	snapshot := struct {
		*catalog.Snapshot
		ExpectedHead *string `json:"expectedHead"`
	}{p.Snapshot, p.Snapshot.ExpectedHead}
	return json.Marshal(struct {
		*catalog.Publication
		Snapshot any `json:"snapshot"`
	}{&p, snapshot})
}
