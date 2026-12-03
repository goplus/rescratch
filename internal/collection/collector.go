package collection

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"image/png"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/model"
)

type Object struct {
	SHA256 string
	Size   int64
}

type Archive interface {
	EnsureRepo(context.Context, string) error
	Check(context.Context, string, string, string) (Object, bool, error)
	Read(context.Context, string, string) ([]byte, bool, error)
	Put(context.Context, string, Object, string, []byte) error
}

type File struct {
	Path string
	Object
}

type ProjectState struct {
	Exists            bool // State 回调根据 projects 行是否存在填充。
	RepoID            string
	CommitID          string
	Format            model.ProjectFormat
	VerifiedModified  *time.Time
	Source            File
	Assets            []string
	Files             []File
	ThumbnailModified *time.Time
	Thumbnail         Object
	Pending           *model.PendingSourceRetry
}

type Result struct {
	Status            model.CollectionResultStatus
	ErrorCode         string
	Metadata          json.RawMessage
	ObservedAt        time.Time
	Modified          *time.Time
	Gone              bool
	Format            model.ProjectFormat
	RepoID            string
	Source            File
	Assets            []string
	Files             []File
	Missing           []model.MissingAsset
	Thumbnail         Object
	FilesComplete     bool
	ReuseSnapshot     bool
	ReusedCommitID    string
	KeepPendingSource bool
}

type Collector struct {
	Scratch      Scratch
	Archive      Archive
	State        func(context.Context, int64) (ProjectState, error)
	PutThumbnail func(context.Context, Object, []byte) error
	Publish      func(context.Context, uuid.UUID, int64, Result) error
	Snapshots    *SnapshotPublisher
	MetadataTTL  time.Duration
}

// RunRound 将已就绪项目直接结算，只把需要归档的项目交给 Sync Worker。
func (c Collector) RunRound(ctx context.Context, pg Postgres, run uuid.UUID, capacity, workers int) error {
	return c.runRoundLocked(ctx, pg, run, capacity, workers, nil)
}

func (c Collector) ResumeRound(ctx context.Context, pg Postgres, run uuid.UUID, capacity, workers int, manifest []byte) error {
	return c.runRoundLocked(ctx, pg, run, capacity, workers, func() error {
		return pg.resume(ctx, run, manifest)
	})
}

func (c Collector) runRoundLocked(ctx context.Context, pg Postgres, run uuid.UUID, capacity, workers int, resume func() error) error {
	if capacity <= 0 || workers <= 0 {
		return errors.New("positive worker count and queue capacity required")
	}
	if c.Snapshots != nil {
		if c.Snapshots.Postgres.DB != pg.DB {
			return errors.New("snapshot publication requires the collection database")
		}
		if c.State == nil {
			c.State = pg.projectState
		}
	}
	if c.MetadataTTL <= 0 || c.Archive == nil || c.State == nil || (c.Publish == nil && c.Snapshots == nil) || c.PutThumbnail == nil {
		return errors.New("collection requires positive metadata TTL, Storage and all publication callbacks")
	}
	// 整轮持有同一把锁，确保恢复不会重置仍在执行的任务。
	release, err := pg.lockRound(ctx)
	if err != nil {
		return err
	}
	defer release()
	if resume != nil {
		if err := resume(); err != nil {
			return err
		}
	}
	if c.Scratch.RecordThrottle == nil {
		c.Scratch.RecordThrottle = pg.RecordThrottle
	}
	var pauseMu sync.Mutex
	var resumeAt time.Time
	c.Scratch.observePause = func(until time.Time) {
		pauseMu.Lock()
		if until.After(resumeAt) {
			resumeAt = until
		}
		pauseMu.Unlock()
	}
	if c.Snapshots != nil {
		publisher := *c.Snapshots
		publisher.repair = c.repairSnapshot
		c.Snapshots = &publisher
		c.Publish = publisher.Publish
	}
	queue := NewQueue(capacity, pg.Statuses)
	err = queue.Run(ctx, run, workers, func(ctx context.Context, run uuid.UUID, n int) ([]ProjectTask, error) {
		for {
			tasks, err := pg.Claim(ctx, run, n)
			if err != nil || len(tasks) == 0 {
				return nil, err
			}
			var handoff []ProjectTask
			for _, task := range tasks {
				if c.Snapshots != nil && task.hasPlan {
					handled, err := c.Snapshots.Replay(ctx, run, task.ProjectID)
					if err != nil {
						return nil, err
					}
					if handled {
						continue
					}
				}
				result, metadata, state, err := c.inspect(ctx, run, task)
				if err != nil {
					return nil, err
				}
				if metadata == nil {
					if err = c.Publish(ctx, run, task.ProjectID, result); err != nil {
						return nil, err
					}
					continue
				}
				task.Metadata = metadata
				task.checkedState = &state
				handoff = append(handoff, task)
			}
			if len(handoff) > 0 {
				return handoff, nil
			}
		}
	}, c.Process)
	if err != nil {
		var pause *RetryAfterError
		if errors.As(err, &pause) && pause.ResumeAt.After(resumeAt) {
			resumeAt = pause.ResumeAt
		}
		if !resumeAt.IsZero() {
			recordCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if recordErr := pg.recordPause(recordCtx, run, resumeAt); recordErr != nil {
				err = errors.Join(err, fmt.Errorf("record collection pause: %w", recordErr))
			}
			if pause != nil && resumeAt.After(pause.ResumeAt) {
				err = errors.Join(&RetryAfterError{ResumeAt: resumeAt}, err)
			}
		}
		return err
	}
	finished, err := pg.Finish(ctx, run)
	if err == nil && !finished {
		return errors.New("collection run still has unfinished tasks")
	}
	return err
}

func (c Collector) inspect(ctx context.Context, run uuid.UUID, task ProjectTask) (Result, *CheckedScratchMetadata, ProjectState, error) {
	state, err := c.State(ctx, task.ProjectID)
	if err != nil {
		return Result{}, nil, state, err
	}
	if state.RepoID == "" {
		state.RepoID = "scratch-" + strconv.FormatInt(task.ProjectID, 10)
	}
	result := Result{RepoID: state.RepoID, ObservedAt: time.Now().UTC()}
	metadata := task.Metadata
	if !c.metadataFresh(task) {
		var status model.CollectionResultStatus
		metadata, status, err = c.Scratch.metadata(ctx, requestKey{run, task.ProjectID})
		if err != nil {
			return result, nil, state, err
		}
		if status != "" {
			result.Status = status
			result.Gone = status == model.CollectionResultInaccessible && state.Exists
			if status == model.CollectionResultFailed {
				result.ErrorCode = "PUBLIC_STATUS_UNCONFIRMED"
			}
			return result, nil, state, nil
		}
	}
	result.setMetadata(metadata)
	if pendingMatches(state.Pending, metadata.modified) || !sameModified(state.VerifiedModified, metadata.modified) || len(state.Files) != len(state.Assets)+1 ||
		state.Source.SHA256 == "" || (c.Snapshots != nil && state.CommitID == "") || !sameModified(state.ThumbnailModified, metadata.modified) || state.Thumbnail.SHA256 == "" {
		return result, metadata, state, nil
	}
	for _, file := range state.Files {
		object, ok, err := c.Archive.Check(ctx, state.RepoID, "sha256", file.SHA256)
		if errors.Is(err, errArchiveUnavailable) {
			object, ok, err = c.Archive.Check(ctx, state.RepoID, "sha256", file.SHA256)
		}
		if errors.Is(err, errArchiveUnavailable) {
			result.Status, result.ErrorCode = model.CollectionResultFailed, "ARCHIVE_UNAVAILABLE"
			return result, nil, state, nil
		}
		ok = ok && object == file.Object
		if err != nil || !ok {
			return result, metadata, state, err
		}
	}
	result.Source, result.Format = state.Source, state.Format
	result.Thumbnail = state.Thumbnail
	result.Status = model.CollectionResultComplete
	result.FilesComplete = true
	result.ReuseSnapshot = true
	result.ReusedCommitID = state.CommitID
	result.Files, result.Assets = state.Files, state.Assets
	return result, nil, state, nil
}

func (r *Result) setMetadata(metadata *CheckedScratchMetadata) {
	r.Metadata = metadata.snapshot
	r.ObservedAt = metadata.observedAt
	r.Modified = metadata.modified
}

func pendingMatches(pending *model.PendingSourceRetry, modified *time.Time) bool {
	return pending != nil && sameModified(pending.Modified, modified)
}

func sameModified(a, b *time.Time) bool { return a != nil && b != nil && a.Equal(*b) }

func (c Collector) metadataFresh(task ProjectTask) bool {
	return task.Metadata != nil && task.Metadata.projectID == task.ProjectID &&
		time.Since(task.Metadata.observedAt) < c.MetadataTTL
}

func (c Collector) Process(ctx context.Context, run uuid.UUID, task ProjectTask) error {
	var result Result
	var state ProjectState
	metadata := task.Metadata
	if task.checkedState != nil && c.metadataFresh(task) {
		state = *task.checkedState
		result.RepoID = state.RepoID
		result.setMetadata(metadata)
	} else {
		var err error
		result, metadata, state, err = c.inspect(ctx, run, task)
		if err != nil {
			return err
		}
	}
	if metadata != nil {
		if err := c.collect(ctx, requestKey{run, task.ProjectID}, metadata, state, &result); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !errors.Is(err, errArchiveUnavailable) {
				return err
			}
			result.Status, result.ErrorCode = model.CollectionResultFailed, "ARCHIVE_UNAVAILABLE"
		}
	}
	return c.Publish(ctx, run, task.ProjectID, result)
}

func (c Collector) collect(ctx context.Context, key requestKey, metadata *CheckedScratchMetadata, state ProjectState, r *Result) error {
	if err := c.Archive.EnsureRepo(ctx, r.RepoID); err != nil {
		return err
	}
	data, source, assets, err := c.source(ctx, key, metadata, state, r)
	if err != nil || r.Status != "" {
		return err
	}
	if source.SHA256 == "" {
		path, refs, err := sourceLayout(data)
		if err != nil {
			r.Status, r.ErrorCode = model.CollectionResultFailed, "INVALID_PROJECT_FILE"
			return nil
		}
		source = File{Path: path, Object: objectOf(data)}
		r.Format = projectFormat(path, data)
		assets = refs
	} else {
		r.Format = state.Format
	}
	for _, name := range assets {
		if !assetName.MatchString(name) {
			r.Status, r.ErrorCode = model.CollectionResultFailed, "INVALID_ASSET_REFERENCE"
			return nil
		}
	}
	if data != nil {
		object, available, err := c.Archive.Check(ctx, r.RepoID, "sha256", source.SHA256)
		if err != nil {
			return err
		}
		if !available || object != source.Object {
			if err = c.Archive.Put(ctx, r.RepoID, source.Object, "", data); err != nil {
				return err
			}
		}
	}
	r.Source = source
	r.Files = []File{source}
	r.Assets = assets
	for _, name := range assets {
		object, missing, err := c.asset(ctx, key, r.RepoID, name, nil)
		if err != nil && !errors.Is(err, errArchiveUnavailable) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil && object.SHA256 != "" {
			r.Files = append(r.Files, File{Path: name, Object: object})
			continue
		}
		if missing == "" {
			// 已校验的源码可供下一轮补件，业务发布方负责原子保存引用。
			r.Status, r.ErrorCode = model.CollectionResultFailed, "ASSET_UNCONFIRMED"
			r.KeepPendingSource = true
			return nil
		}
		r.Missing = append(r.Missing, model.MissingAsset{MD5Ext: name, Reason: missing})
	}
	r.FilesComplete = len(r.Missing) == 0
	r.Thumbnail = state.Thumbnail
	if r.Thumbnail.SHA256 == "" || !sameModified(state.ThumbnailModified, r.Modified) {
		r.Thumbnail = Object{}
		id := strconv.FormatInt(key.project, 10)
		out, err := c.Scratch.get(ctx, key, model.EndpointThumbnail, "project:"+id,
			strings.TrimRight(c.Scratch.ThumbnailURL, "/")+"/"+id+"_480x360.png", func(data []byte) string {
				config, err := png.DecodeConfig(bytes.NewReader(data))
				if err != nil || config.Width > 480 || config.Height > 360 {
					return "INVALID_THUMBNAIL"
				}
				if _, err := png.Decode(bytes.NewReader(data)); err != nil {
					return "INVALID_THUMBNAIL"
				}
				return ""
			})
		if err != nil {
			return err
		}
		if out.code != "" {
			r.Status, r.ErrorCode = model.CollectionResultFailed, "THUMBNAIL_UNAVAILABLE"
			return nil
		}
		object := objectOf(out.body)
		if err = c.PutThumbnail(ctx, object, out.body); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.Status, r.ErrorCode = model.CollectionResultFailed, "THUMBNAIL_UNAVAILABLE"
			return nil
		}
		r.Thumbnail = object
	}
	r.Status = model.CollectionResultComplete
	if !r.FilesComplete {
		r.Status = model.CollectionResultPartial
	}
	return nil
}

func (c Collector) source(ctx context.Context, key requestKey, metadata *CheckedScratchMetadata, state ProjectState, r *Result) ([]byte, File, []string, error) {
	if pending := state.Pending; pendingMatches(pending, metadata.modified) {
		_, available, err := c.Archive.Check(ctx, pending.RepoID, "sha256", pending.SourceSHA256)
		if err != nil {
			return nil, File{}, nil, err
		}
		if available {
			data, ok, err := c.Archive.Read(ctx, pending.RepoID, pending.SourceSHA256)
			if err != nil && !errors.Is(err, errArchiveUnavailable) {
				return nil, File{}, nil, err
			}
			if ok && objectOf(data).SHA256 == pending.SourceSHA256 {
				return data, File{}, nil, nil
			}
		}
		// 待补源码无法复用时以当前上游原件重新核验。
	} else if sameModified(state.VerifiedModified, metadata.modified) && state.Source.SHA256 != "" {
		_, ok, err := c.Archive.Check(ctx, r.RepoID, "sha256", state.Source.SHA256)
		if err != nil {
			return nil, File{}, nil, err
		}
		if ok {
			return nil, state.Source, state.Assets, nil
		}
	}
	out, err := c.Scratch.project(ctx, key, metadata)
	if err != nil {
		return nil, File{}, nil, err
	}
	if out.status == http.StatusForbidden {
		fresh, status, err := c.Scratch.metadata(ctx, key)
		if err != nil {
			return nil, File{}, nil, err
		}
		if status != "" {
			r.Metadata = nil
			r.Modified = nil
			r.ObservedAt = time.Now().UTC()
			r.Status = status
			r.Gone = status == model.CollectionResultInaccessible && state.Exists
			if status == model.CollectionResultFailed {
				r.ErrorCode = "PUBLIC_STATUS_UNCONFIRMED"
			}
			return nil, File{}, nil, nil
		}
		r.setMetadata(fresh)
		out, err = c.Scratch.project(ctx, key, fresh)
		if err != nil {
			return nil, File{}, nil, err
		}
	}
	if out.code != "" {
		r.Status, r.ErrorCode = model.CollectionResultFailed, "PROJECT_FILE_UNAVAILABLE"
		if out.status == http.StatusForbidden {
			r.ErrorCode = "PROJECT_FILE_FORBIDDEN"
		}
		return nil, File{}, nil, nil
	}
	return out.body, File{}, nil, nil
}

var assetName = regexp.MustCompile(`^[a-f0-9]{32}[.][a-z0-9]{1,16}$`)

func (c Collector) asset(ctx context.Context, key requestKey, repo, name string, expected *Object) (Object, model.MissingAssetReason, error) {
	digest := name[:32]
	object, ok, err := c.Archive.Check(ctx, repo, "md5", digest)
	if err != nil || ok && (expected == nil || object == *expected) {
		return object, "", err
	}
	type location struct {
		kind model.EndpointKind
		base string
	}
	var confirmed int
	reason := model.MissingAssetReasonMissing
	for _, loc := range []location{{model.EndpointAsset, c.Scratch.AssetURL}, {model.EndpointAssetBackup, c.Scratch.BackupURL}} {
		out, err := c.Scratch.get(ctx, key, loc.kind, name, strings.TrimRight(loc.base, "/")+"/"+name+"/get/", func(data []byte) string {
			if fmt.Sprintf("%x", md5.Sum(data)) != digest {
				return "ASSET_HASH_MISMATCH"
			}
			if expected != nil && objectOf(data) != *expected {
				return "ASSET_HASH_MISMATCH"
			}
			return ""
		})
		if err != nil {
			return Object{}, "", err
		}
		switch {
		case out.code == "":
			object = objectOf(out.body)
			return object, "", c.Archive.Put(ctx, repo, object, digest, out.body)
		case out.code == "ASSET_HASH_MISMATCH":
			confirmed++
			reason = model.MissingAssetReasonBadHash
		case out.code == "UPSTREAM_HTTP_404":
			confirmed++
		}
	}
	if confirmed == 2 {
		return Object{}, reason, nil
	}
	return Object{}, "", nil
}

func objectOf(data []byte) Object {
	return Object{fmt.Sprintf("%x", sha256.Sum256(data)), int64(len(data))}
}

func sourceLayout(data []byte) (string, []string, error) {
	switch {
	case bytes.HasPrefix(data, []byte("ScratchV01")) || bytes.HasPrefix(data, []byte("ScratchV02")):
		return "project.sb", nil, nil
	case bytes.HasPrefix(data, []byte("PK\x03\x04")):
		archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			return "", nil, err
		}
		for _, file := range archive.File {
			if file.Name == "project.json" && !file.FileInfo().IsDir() {
				return "project.sb2", nil, nil
			}
		}
		return "", nil, errors.New("Scratch 2 archive has no project.json")
	case bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")):
		type asset struct {
			MD5Ext     json.RawMessage `json:"md5ext"`
			AssetID    string          `json:"assetId"`
			DataFormat string          `json:"dataFormat"`
		}
		type target struct {
			Costumes []asset
			Sounds   []asset
		}
		var project struct {
			Targets []target
			scratch2Target
		}
		if err := json.Unmarshal(data, &project); err != nil {
			return "", nil, err
		}
		var names []string
		if project.Targets == nil {
			if project.Name == "" {
				return "", nil, errors.New("unrecognized Scratch JSON project")
			}
			names = project.assetNames(nil)
		}
		for _, target := range project.Targets {
			for _, group := range [][]asset{target.Costumes, target.Sounds} {
				for _, asset := range group {
					var name string
					if asset.MD5Ext == nil {
						name = asset.AssetID + "." + asset.DataFormat
					} else if err := json.Unmarshal(asset.MD5Ext, &name); err != nil {
						name = ""
					}
					names = append(names, name)
				}
			}
		}
		slices.Sort(names)
		return "project.json", slices.Compact(names), nil
	default:
		return "project.bin", nil, nil
	}
}

type scratch2Target struct {
	Name     string `json:"objName"`
	Costumes []struct {
		Base string `json:"baseLayerMD5"`
		Text string `json:"textLayerMD5"`
	}
	Sounds []struct {
		MD5 string `json:"md5"`
	}
	Children []scratch2Target
	PenLayer string `json:"penLayerMD5"`
}

func (t scratch2Target) assetNames(names []string) []string {
	if t.PenLayer != "" {
		names = append(names, t.PenLayer)
	}
	for _, costume := range t.Costumes {
		names = append(names, costume.Base)
		if costume.Text != "" {
			names = append(names, costume.Text)
		}
	}
	for _, sound := range t.Sounds {
		names = append(names, sound.MD5)
	}
	for _, child := range t.Children {
		if child.Name != "" {
			names = child.assetNames(names)
		}
	}
	return names
}
