package collect

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

func (s *Worker) State(ctx context.Context, id int64) (ProjectState, error) {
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
	var pending PendingSourceRetry
	err = s.pg.DB.QueryRowContext(ctx, `SELECT project_id,repo_id,source_sha256,observed_at,modified FROM sync.pending_source_retries WHERE project_id=$1`, id).
		Scan(&pending.ProjectID, &pending.RepoID, &pending.SourceSHA256, &pending.ObservedAt, &pending.Modified)
	if err == nil {
		state.Pending = &pending
	} else if !errors.Is(err, sql.ErrNoRows) {
		return state, err
	}
	return state, nil
}

func (s *Worker) Publish(ctx context.Context, run uuid.UUID, id int64, result Result) error {
	return s.PublishWithTask(ctx, run, strconv.FormatInt(id, 10), id, result)
}

// PublishWithTask 同时保存执行尝试编号和调度任务编号，避免重试时把作品编号误当成任务编号。
func (s *Worker) PublishWithTask(ctx context.Context, run uuid.UUID, taskID string, id int64, result Result) error {
	return s.PublishWithAttempt(ctx, run, run, taskID, id, result)
}

// PublishWithAttempt 将发布计划所属派发与本次请求统计所属派发分开。
// 断点续跑时计划仍属于首个派发，但请求统计必须计入当前重试派发。
func (s *Worker) PublishWithAttempt(ctx context.Context, planRun, attemptRun uuid.UUID, taskID string, id int64, result Result) error {
	ctx, endPublish := measure(ctx, "publishing")
	defer endPublish()
	p := archiveapi.Publication{RepoID: result.RepoID, ObservedAt: result.ObservedAt, Status: result.Status, Result: "error", ErrorCode: result.ErrorCode,
		Provenance: &archiveapi.Provenance{RunID: &planRun, TaskID: taskID}}
	if result.Status == "inaccessible" {
		p.Result = "gone"
	}
	if len(result.Metadata) > 0 {
		var m scratch.MetadataSnapshot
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
		p.RawMetadata = &archiveapi.Object{SHA256: raw.SHA256, Size: raw.Size}
	}
	if result.Thumbnail.SHA256 != "" {
		thumb := archiveapi.Object(result.Thumbnail)
		p.Thumbnail = &thumb
	}
	if result.Status == "complete" || result.Status == "partial" || (result.ErrorCode == "THUMBNAIL_UNAVAILABLE" && result.Source.SHA256 != "") {
		p.Result = "ok"
		p.Source = &archiveapi.Source{RepositoryFile: archiveapi.RepositoryFile{Path: result.Source.Path, SHA256: result.Source.SHA256, Size: result.Source.Size}, Format: result.Format}
		snapshot := &archiveapi.Snapshot{Kind: archivebase.SnapshotKindReplace, ExpectedHead: result.Head}
		objects := map[string]archiveapi.Object{}
		for _, f := range result.Files {
			snapshot.Files = append(snapshot.Files, archiveapi.RepositoryFile{Path: f.Path, SHA256: f.SHA256, Size: f.Size})
			objects[f.Path] = archiveapi.Object(f.Object)
		}
		if result.ReuseSnapshot {
			snapshot = &archiveapi.Snapshot{Kind: archivebase.SnapshotKindReuse, CommitID: result.CommitID}
		}
		p.Snapshot = snapshot
		reasons := map[string]archiveapi.MissingAssetReason{}
		for _, m := range result.Missing {
			reasons[m.MD5Ext] = m.Reason
		}
		for _, name := range result.Assets {
			a := archiveapi.Asset{MD5Ext: name}
			if obj, ok := objects[name]; ok {
				a.Status = "ok"
				a.Object = &obj
			} else {
				a.Status = archivebase.VersionAssetStatus(reasons[name])
			}
			p.Assets = append(p.Assets, a)
		}
	}
	var summary archiveapi.RequestSummary
	err := s.pg.DB.QueryRowContext(ctx, `SELECT count(*),sum(response_bytes),sum(duration_ms) FROM sync.request_attempts WHERE run_id=$1 AND project_id=$2`, attemptRun, id).Scan(&summary.RequestCount, &summary.ResponseBytes, &summary.DurationMS)
	if err != nil {
		return err
	}
	p.RequestSummary = &summary
	body, err := archiveapi.MarshalPublication(p)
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
 VALUES($1,$2,$3,$4,$5,$6,$4,$7,'publishing') ON CONFLICT(run_id,project_id) DO NOTHING`, planRun, id, p.RepoID, key, string(body), string(settle), digest)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE sync.collection_run_results SET phase='publishing',phase_updated_at=now(),plan_reason=nullif($3,'') WHERE run_id=$1 AND project_id=$2 AND status='collecting'`, planRun, id, result.Reason)
	if err != nil {
		return err
	}
	if err = commitStats(ctx, tx, planRun, id, nil); err != nil {
		return err
	}
	return s.replayPublication(ctx, planRun, id, endPublish)
}
