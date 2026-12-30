package collect

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/executor/plan"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
	sourceScratch "github.com/goplus/rescratch/internal/source/scratch"
	"golang.org/x/sync/semaphore"
)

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
	Head              *string
	CommitID          string
	Format            archivebase.ProjectFormat
	Exists            bool // State 回调根据 projects 行是否存在填充。
	RepoID            string
	VerifiedModified  *time.Time
	Source            File
	Assets            []string
	Files             []File
	ThumbnailModified *time.Time
	Thumbnail         Object
	Pending           *PendingSourceRetry
}

// Verdict 保存本次检查的结论及用于发布的观测数据。
type Verdict struct {
	Reason            plan.Reason
	Status            archiveapi.CollectionResultStatus
	ErrorCode         string
	Metadata          json.RawMessage
	ObservedAt        time.Time
	Gone              bool
	KeepPendingSource bool
}

type Result struct {
	ProjectState
	Verdict
	Modified      *time.Time
	Missing       []archiveapi.MissingAsset
	FilesComplete bool
	ReuseSnapshot bool
}

// publicationBase 只继承仓库和版本标识。源码、素材与缩略图经本轮核验后再填入，避免发布旧对象。
// 新增需要直接继承的发布字段时，在这里同步添加。
func (s ProjectState) publicationBase() ProjectState {
	return ProjectState{RepoID: s.RepoID, Head: s.Head, CommitID: s.CommitID, Format: s.Format}
}

type Planner interface {
	State(context.Context, int64) (ProjectState, error)
}
type PhaseSetter interface {
	SetPhase(context.Context, uuid.UUID, int64, string) error
}
type Publisher interface {
	Publish(context.Context, uuid.UUID, int64, Result) error
}

type Collector struct {
	directMin    int64
	direct       *uploadQueues
	directClient *http.Client
	Scratch      scratch.Client
	Archive      Archive
	Planner      Planner
	PhaseSetter  PhaseSetter
	Publisher    Publisher
	MetadataTTL  time.Duration
	// ProjectBudget 从首次检查开始，覆盖后续排队、采集和发布。零值表示不限制。
	ProjectBudget time.Duration
	// Checkers 是并发检查元数据的数量；AssetWorkers 是共享素材池的并发数。
	// 两者都只影响本机调度，所有上游请求仍逐个经过共享 RateGate。
	Checkers     int
	AssetWorkers int
	// assetJobs 由 RunRound 在单轮内建立，直接调用 Process 时为空并退回作品内并发。
	assetJobs     chan assetJob
	checkedAssets map[string]Object // 仅当前作品的已核对摘要，缺失项仍需下载
	// 常驻执行器上所有作品和补件共享。
	assetSlots, checkSlots, uploadSlots, bodySlots chan struct{}
	bodyBytes                                      *semaphore.Weighted
}

// assetConcurrency 是单个作品内部同时处理的素材数，仅在直接调用 Process 时使用。
const assetConcurrency = 4

// assetQueueFactor 决定共享素材池的排队深度，避免慢归档时无上限领取任务。
const assetQueueFactor = 4

// errProjectBudgetExceeded 表示单作品超出时间预算，只结算当前作品，不中止整轮。
var errProjectBudgetExceeded = errors.New("project time budget exceeded")

// RunRound 驱动一轮采集：并发检查元数据、按作品并行采集、共享素材池，
// 三个队列都有容量上限，排空后才结算本轮。
func (c Collector) RunRound(ctx context.Context, pg Postgres, run uuid.UUID, capacity, workers int) error {
	if capacity <= 0 || workers <= 0 {
		return errors.New("positive worker count and queue capacity required")
	}
	if c.MetadataTTL <= 0 || c.Archive == nil || c.Planner == nil || c.Publisher == nil {
		return errors.New("collection requires positive metadata TTL, Storage and all publication callbacks")
	}
	if c.Scratch.RecordThrottle == nil {
		c.Scratch.RecordThrottle = pg.RecordThrottle
	}
	roundCtx, cancelRound := withStageCancellation(ctx)
	defer cancelRound(nil)
	var pauseMu sync.Mutex
	var resumeAt time.Time
	c.Scratch.ObservePause = func(until time.Time) {
		pauseMu.Lock()
		if until.After(resumeAt) {
			resumeAt = until
		}
		pauseMu.Unlock()
		// 长暂停作用于整轮，不等待作品按素材顺序汇总错误。
		cancelRound(&scratch.RetryAfterError{ResumeAt: until})
	}

	roundCtx = withDiscussionSource(roundCtx, c.Scratch)

	// 素材池全轮共享：同一作品的素材和不同作品的素材都能同时在途。
	assetJobs := make(chan assetJob, c.assetWorkerCount()*assetQueueFactor)
	c.assetJobs = assetJobs
	var assetPool sync.WaitGroup
	for range c.assetWorkerCount() {
		assetPool.Go(func() { c.assetWorker(assetJobs) })
	}

	// 检查队列：领取后逐条并发检查，结果立即交接，不等待整批返回。
	claimed := make(chan ProjectTask)
	ready := make(chan readyProject)
	var checkers sync.WaitGroup
	for range c.checkerCount() {
		checkers.Go(func() {
			for task := range claimed {
				if err := c.check(roundCtx, pg, run, task, ready); err != nil {
					cancelRound(err)
					return
				}
			}
		})
	}
	var claiming sync.WaitGroup
	claimedStats := make(map[int64]*stageStats)
	claiming.Go(func() {
		defer close(claimed)
		for roundCtx.Err() == nil {
			tasks, err := pg.Claim(roundCtx, run, c.checkerCount())
			if err != nil {
				if roundCtx.Err() == nil {
					cancelRound(err)
				}
				return
			}
			if len(tasks) == 0 {
				return
			}
			// Claim 已将整批置为检查中，即使投递中途取消也需要回收。
			claimedAt := time.Now()
			for i := range tasks {
				tasks[i].stats = &stageStats{queued: claimedAt}
				claimedStats[tasks[i].ProjectID] = tasks[i].stats
			}
			for _, task := range tasks {
				select {
				case claimed <- task:
				case <-roundCtx.Done():
					return
				}
			}
		}
	})
	go func() {
		claiming.Wait()
		checkers.Wait()
		close(ready)
	}()

	queue := newProjectQueue(capacity, pg.Statuses)
	err := queue.run(roundCtx, run, workers, func(ctx context.Context, run uuid.UUID, n int) ([]readyProject, error) {
		return c.nextTasks(ctx, ready, n)
	}, func(ctx context.Context, run uuid.UUID, task readyProject) error {
		ctx = context.WithValue(ctx, statsKey{}, task.stats)
		task.stats.finishQueue(stageEnd(ctx))
		err := pg.settleTaskFailure(ctx, run, task.ProjectID, c.resume(ctx, run, task))
		if err != nil {
			cancelRound(err)
		}
		return err
	})
	cancelRound(err)
	claiming.Wait()
	checkers.Wait()
	close(assetJobs)
	assetPool.Wait()
	var pause *scratch.RetryAfterError
	if errors.As(err, &pause) && pause.ResumeAt.After(resumeAt) {
		resumeAt = pause.ResumeAt
	}
	if !resumeAt.IsZero() && (pause == nil || resumeAt.After(pause.ResumeAt)) {
		err = errors.Join(&scratch.RetryAfterError{ResumeAt: resumeAt}, err)
	}
	if err != nil {
		// 中止时仍在检查阶段的作品退回可重领状态；已进入采集的作品沿用恢复流程。
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		if releaseErr := pg.releaseChecking(cleanup, run, claimedStats, stageEnd(roundCtx)); releaseErr != nil {
			err = errors.Join(err, fmt.Errorf("release checked tasks: %w", releaseErr))
		}
		cancel()
		if !resumeAt.IsZero() {
			recordCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if recordErr := pg.recordPause(recordCtx, run, resumeAt); recordErr != nil {
				err = errors.Join(err, fmt.Errorf("record collection pause: %w", recordErr))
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

// checkerCount 是并发检查元数据的数量，零值使用 2。
func (c Collector) checkerCount() int {
	if c.Checkers > 0 {
		return c.Checkers
	}
	return 2
}

// assetWorkerCount 是共享素材池的并发数，零值使用 4。
func (c Collector) assetWorkerCount() int {
	if c.AssetWorkers > 0 {
		return c.AssetWorkers
	}
	return assetConcurrency
}

// nextTasks 从已检查队列取出最多 n 个作品交给作品 Worker，队列关闭时返回空批次。
func (c Collector) nextTasks(ctx context.Context, ready <-chan readyProject, n int) ([]readyProject, error) {
	select {
	case task, ok := <-ready:
		if !ok {
			return nil, nil
		}
		batch := []readyProject{task}
		for len(batch) < n {
			select {
			case task, ok := <-ready:
				if !ok {
					return batch, nil
				}
				batch = append(batch, task)
			default:
				return batch, nil
			}
		}
		return batch, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// check 检查一个已领取的作品：能直接结算的当场结算，其余交给作品队列继续采集。
func (c Collector) check(ctx context.Context, pg Postgres, run uuid.UUID, task ProjectTask, ready chan<- readyProject) error {
	ctx = context.WithValue(ctx, statsKey{}, task.stats)
	task.stats.finishQueue(stageEnd(ctx))
	task.deadline = c.projectDeadline()
	taskCtx, cancel := withBudget(ctx, task.deadline)
	defer cancel()
	result, metadata, state, err := c.Check(taskCtx, run, task)
	if err == nil {
		if metadata == nil {
			err = c.Publisher.Publish(taskCtx, run, task.ProjectID, result)
		} else {
			task.Metadata = metadata
			task.stats.queued = time.Now()
			task.stats.queueDeadline = task.deadline
			select {
			case ready <- readyProject{ProjectTask: task, state: state, reason: result.Reason}:
				return nil
			case <-taskCtx.Done():
				task.stats.finishQueue(stageEnd(ctx))
				err = taskCtx.Err()
			}
		}
	}
	return pg.settleTaskFailure(ctx, run, task.ProjectID, budgetError(taskCtx, err))
}

// projectDeadline 返回本次领取的任务的时间预算截止时间，零值表示不限制。
func (c Collector) projectDeadline() time.Time {
	if c.ProjectBudget <= 0 {
		return time.Time{}
	}
	return time.Now().Add(c.ProjectBudget)
}

// withBudget 把预算截止时间绑定到任务上下文，超时原因与整轮取消分开。
func withBudget(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	if deadline.IsZero() {
		return context.WithCancel(ctx)
	}
	return context.WithDeadlineCause(ctx, deadline, errProjectBudgetExceeded)
}

// budgetError 把预算超时换成可识别的错误，其他取消原因保持原样。
func budgetError(ctx context.Context, err error) error {
	if err != nil && errors.Is(context.Cause(ctx), errProjectBudgetExceeded) {
		return errProjectBudgetExceeded
	}
	return err
}

// Check 根据当前元数据决定直接发布或交给下载队列。
func (c Collector) Check(ctx context.Context, run uuid.UUID, task ProjectTask) (Result, *scratch.CheckedScratchMetadata, ProjectState, error) {
	ctx, end := measure(ctx, "checking")
	defer end()
	stop := archiveTimer(ctx, "state")
	state, err := c.Planner.State(ctx, task.ProjectID)
	stop()
	if err != nil {
		return Result{}, nil, state, err
	}
	if state.RepoID == "" {
		return Result{}, nil, state, &archiveapi.Error{Kind: archiveapi.Transient, Code: "INVALID_RESPONSE", Cause: errors.New("catalog returned an empty repository ID")}
	}
	result := Result{ProjectState: state.publicationBase(), Verdict: Verdict{ObservedAt: time.Now().UTC()}}
	metadata := task.Metadata
	if !c.metadataFresh(task) {
		var status archiveapi.CollectionResultStatus
		stop = archiveTimer(ctx, "metadata")
		metadata, status, err = c.Scratch.Metadata(scratch.WithMeasure(ctx, measure), scratch.RequestKey{Run: run, Project: task.ProjectID})
		stop()
		if err != nil {
			return result, nil, state, err
		}
		if status != "" {
			result.Status = status
			result.Gone = status == archiveapi.CollectionResultInaccessible && state.Exists
			if status == archiveapi.CollectionResultFailed {
				result.ErrorCode = "PUBLIC_STATUS_UNCONFIRMED"
			}
			return result, nil, state, nil
		}
	}
	result.setMetadata(metadata)
	action, reason := plan.Decide(plan.State{
		Pending: state.Pending != nil, VerifiedModified: state.VerifiedModified, ThumbnailModified: state.ThumbnailModified,
		Files: len(state.Files), Assets: len(state.Assets), HasSource: state.Source.SHA256 != "", HasThumbnail: state.Thumbnail.SHA256 != "",
	}, metadata.Modified)
	result.Reason = reason
	if action == plan.Collect {
		return result, metadata, state, nil
	}
	for _, file := range state.Files {
		object, ok, err := c.Archive.Check(ctx, state.RepoID, "sha256", file.SHA256)
		ok = ok && object == file.Object
		if err != nil || !ok {
			result.Reason = plan.ReasonAssetGap
			return result, metadata, state, err
		}
	}
	result.Source = state.Source
	result.Thumbnail = state.Thumbnail
	result.Status = archiveapi.CollectionResultComplete
	result.FilesComplete = true
	result.ReuseSnapshot = true
	result.Assets = state.Assets
	result.Files = state.Files
	return result, nil, state, nil
}

func (r *Result) setMetadata(metadata *scratch.CheckedScratchMetadata) {
	r.Metadata = metadata.Snapshot
	r.ObservedAt = metadata.ObservedAt
	r.Modified = metadata.Modified
}

func sameModified(a, b *time.Time) bool { return a != nil && b != nil && a.Equal(*b) }

func (c Collector) metadataFresh(task ProjectTask) bool {
	return task.Metadata != nil && task.Metadata.ProjectID == task.ProjectID &&
		time.Since(task.Metadata.ObservedAt) < c.MetadataTTL
}

// Process 直接采集单个作品，不经过队列。
func (c Collector) Process(ctx context.Context, run uuid.UUID, task ProjectTask) error {
	ctx, cancel := withBudget(ctx, task.deadline)
	defer cancel()
	result, metadata, state, err := c.Check(ctx, run, task)
	if err == nil {
		err = c.finish(ctx, run, task.ProjectID, result, metadata, state)
	}
	return budgetError(ctx, err)
}

func (c Collector) resume(ctx context.Context, run uuid.UUID, job readyProject) error {
	if !c.metadataFresh(job.ProjectTask) {
		return c.Process(ctx, run, job.ProjectTask)
	}
	ctx, cancel := withBudget(ctx, job.deadline)
	defer cancel()
	state := job.state
	result := Result{ProjectState: state.publicationBase(), Verdict: Verdict{Reason: job.reason}}
	result.setMetadata(job.Metadata)
	return budgetError(ctx, c.finish(ctx, run, job.ProjectID, result, job.Metadata, state))
}

func (c Collector) finish(ctx context.Context, run uuid.UUID, id int64, result Result, metadata *scratch.CheckedScratchMetadata, state ProjectState) error {
	if metadata != nil {
		if err := c.collect(ctx, scratch.RequestKey{Run: run, Project: id}, metadata, state, &result); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
	}
	return c.Publisher.Publish(ctx, run, id, result)
}

func (c Collector) collect(ctx context.Context, key scratch.RequestKey, metadata *scratch.CheckedScratchMetadata, state ProjectState, r *Result) error {
	if err := c.Archive.EnsureRepo(ctx, r.RepoID); err != nil {
		return err
	}
	if c.PhaseSetter != nil {
		if err := c.PhaseSetter.SetPhase(ctx, key.Run, key.Project, "downloading"); err != nil {
			return err
		}
	}
	downloadCtx, endDownload := measure(ctx, "downloading")
	defer endDownload()
	releaseSource, err := c.sourceBudget(ctx)
	if err != nil {
		return err
	}
	defer releaseSource()
	data, source, assets, err := c.source(downloadCtx, key, metadata, state, r)
	if err != nil || r.Status != "" {
		return err
	}
	if source.SHA256 == "" {
		stop := archiveTimer(ctx, "source_parse")
		path, refs, err := sourceLayout(data)
		stop()
		if err != nil {
			r.Status, r.ErrorCode = archiveapi.CollectionResultFailed, "INVALID_PROJECT_FILE"
			return nil
		}
		source = File{Path: path, Object: objectOf(data)}
		switch path {
		case "project.sb":
			r.Format = archivebase.ProjectFormatScratch1
		case "project.sb2":
			r.Format = archivebase.ProjectFormatSB2Zip
		case "project.json":
			var doc struct {
				Targets json.RawMessage `json:"targets"`
			}
			_ = json.Unmarshal(data, &doc)
			if doc.Targets != nil {
				r.Format = archivebase.ProjectFormatScratch3JSON
			} else {
				r.Format = archivebase.ProjectFormatScratch2JSON
			}
		default:
			r.Format = archivebase.ProjectFormatUnknown
		}
		assets = refs
	}
	for _, name := range assets {
		if !assetName.MatchString(name) {
			r.Status, r.ErrorCode = archiveapi.CollectionResultFailed, "INVALID_ASSET_REFERENCE"
			return nil
		}
	}
	endDownload()
	if c.PhaseSetter != nil {
		if err := c.PhaseSetter.SetPhase(ctx, key.Run, key.Project, "uploading"); err != nil {
			return err
		}
	}
	if data != nil {
		object, available, err := c.Archive.Check(ctx, r.RepoID, "sha256", source.SHA256)
		if err != nil {
			return err
		}
		if !available || object != source.Object {
			if c.directMin > 0 {
				if err = takeAssetSlot(ctx, c.uploadSlots, "asset_put_wait"); err != nil {
					return err
				}
			}
			err = c.putFile(ctx, r.RepoID, source.Path, source.Object, "", data)
			if c.directMin > 0 {
				releaseAssetSlot(c.uploadSlots)
			}
			if err != nil {
				return err
			}
		}
	}
	releaseSource()
	r.Source = source
	r.Files = []File{source}
	r.Assets = assets
	stopAssets := archiveTimer(ctx, "assets_wall")
	outcomes, err := c.assets(ctx, key, r.RepoID, assets)
	stopAssets()
	if err != nil {
		return err
	}
	// 同一作品的素材全部结束后按输入顺序合并，单个素材失败不打断其他素材。
	for _, out := range outcomes {
		if out.err != nil {
			return out.err
		}
	}
	for _, out := range outcomes {
		if out.object.SHA256 != "" {
			r.Files = append(r.Files, File{Path: out.name, Object: out.object})
			continue
		}
		if out.missing == "" {
			// 已校验的源码可供下一轮补件，业务发布方负责原子保存引用。
			r.Status, r.ErrorCode = archiveapi.CollectionResultFailed, "ASSET_UNCONFIRMED"
			r.KeepPendingSource = true
			return nil
		}
		r.Missing = append(r.Missing, archiveapi.MissingAsset{MD5Ext: out.name, Reason: out.missing})
	}
	r.FilesComplete = len(r.Missing) == 0
	r.Thumbnail = state.Thumbnail
	if r.Thumbnail.SHA256 == "" || !sameModified(state.ThumbnailModified, r.Modified) {
		r.Thumbnail = Object{}
		id := strconv.FormatInt(key.Project, 10)
		thumbCtx, endThumb := measure(ctx, "downloading")
		stop := archiveTimer(ctx, "thumbnail_download")
		out, err := c.Scratch.Get(scratch.WithMeasure(thumbCtx, measure), key, archiveapi.EndpointThumbnail, "project:"+id,
			strings.TrimRight(c.Scratch.Endpoints.Thumbnail, "/")+"/"+id+"_480x360.png", thumbnailVerdict)
		stop()
		endThumb()
		if err != nil {
			return err
		}
		if !out.OK() {
			if transient := out.TransientFailure(); transient != nil {
				return transient
			}
			r.Status, r.ErrorCode = archiveapi.CollectionResultFailed, "THUMBNAIL_UNAVAILABLE"
			return nil
		}
		object := objectOf(out.Body)
		if err = c.Archive.Put(ctx, r.RepoID, object, "", out.Body); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		r.Thumbnail = object
	}
	r.Status = archiveapi.CollectionResultComplete
	if !r.FilesComplete {
		r.Status = archiveapi.CollectionResultPartial
	}
	return nil
}

func thumbnailVerdict(data []byte) scratch.Verdict {
	_, err := sourceScratch.CheckThumbnail(data)
	if err == nil || errors.Is(err, sourceScratch.ErrUnsupportedThumbnail) {
		return scratch.VerdictOK
	}
	return scratch.VerdictInvalidFormat
}

func (c Collector) source(ctx context.Context, key scratch.RequestKey, metadata *scratch.CheckedScratchMetadata, state ProjectState, r *Result) ([]byte, File, []string, error) {
	if pending := state.Pending; pending != nil {
		if sameModified(pending.Modified, metadata.Modified) {
			_, available, err := c.Archive.Check(ctx, pending.RepoID, "sha256", pending.SourceSHA256)
			if err != nil {
				return nil, File{}, nil, err
			}
			if available {
				data, ok, err := c.Archive.Read(ctx, pending.RepoID, pending.SourceSHA256)
				if err != nil {
					return nil, File{}, nil, err
				}
				if ok && objectOf(data).SHA256 == pending.SourceSHA256 {
					return data, File{}, nil, nil
				}
			}
		}
		// 待补源码无法复用时以当前上游原件重新核验。
	} else if sameModified(state.VerifiedModified, metadata.Modified) && state.Source.SHA256 != "" {
		_, ok, err := c.Archive.Check(ctx, r.RepoID, "sha256", state.Source.SHA256)
		if err != nil {
			return nil, File{}, nil, err
		}
		if ok {
			return nil, state.Source, state.Assets, nil
		}
	}
	stop := archiveTimer(ctx, "source_download")
	out, err := c.Scratch.Project(scratch.WithMeasure(ctx, measure), key, metadata)
	stop()
	if err != nil {
		return nil, File{}, nil, err
	}
	if out.Status == http.StatusForbidden {
		fresh, status, err := c.Scratch.Metadata(scratch.WithMeasure(ctx, measure), key)
		if err != nil {
			return nil, File{}, nil, err
		}
		if status != "" {
			r.Metadata = nil
			r.Modified = nil
			r.ObservedAt = time.Now().UTC()
			r.Status = status
			r.Gone = status == archiveapi.CollectionResultInaccessible && state.Exists
			if status == archiveapi.CollectionResultFailed {
				r.ErrorCode = "PUBLIC_STATUS_UNCONFIRMED"
			}
			return nil, File{}, nil, nil
		}
		r.setMetadata(fresh)
		stop = archiveTimer(ctx, "source_download")
		out, err = c.Scratch.Project(scratch.WithMeasure(ctx, measure), key, fresh)
		stop()
		if err != nil {
			return nil, File{}, nil, err
		}
	}
	if !out.OK() {
		if transient := out.TransientFailure(); transient != nil {
			return nil, File{}, nil, transient
		}
		r.Status, r.ErrorCode = archiveapi.CollectionResultFailed, "PROJECT_FILE_UNAVAILABLE"
		if out.Status == http.StatusForbidden {
			r.ErrorCode = "PROJECT_FILE_FORBIDDEN"
		}
		return nil, File{}, nil, nil
	}
	return out.Body, File{}, nil, nil
}

var assetName = regexp.MustCompile(`^[a-f0-9]{32}[.][a-z0-9]{1,16}$`)

type assetOutcome struct {
	name    string
	object  Object
	missing archiveapi.MissingAssetReason
	err     error
}

// assetJob 是共享素材池的一个任务，group 汇总同一作品的全部素材。
type assetJob struct {
	ctx   context.Context
	key   scratch.RequestKey
	repo  string
	index int
	group *assetGroup
}

type assetGroup struct {
	names    []string
	outcomes []assetOutcome
	pending  sync.WaitGroup
	queued   time.Time
	taken    []atomic.Bool
}

// assetWorker 从共享素材池取任务，结果按下标写回所属作品。
func (c Collector) assetWorker(jobs <-chan assetJob) {
	for job := range jobs {
		if !job.group.taken[job.index].CompareAndSwap(false, true) {
			continue
		}
		statsFrom(job.ctx).add("waitAssetQueue", elapsedWithinBudget(job.ctx, job.group.queued, stageEnd(job.ctx)))
		name := job.group.names[job.index]
		out := assetOutcome{name: name, err: job.ctx.Err()}
		if out.err == nil {
			out.object, out.missing, out.err = c.asset(job.ctx, job.key, job.repo, name, nil)
		}
		job.group.outcomes[job.index] = out
		job.group.pending.Done()
	}
}

// assets 处理一个作品的素材，结果按输入顺序返回，便于按原有规则合并缺件。
// 单轮内素材进全轮共享池；直接调用 Process 时退回作品内固定并发。
func (c Collector) assets(ctx context.Context, key scratch.RequestKey, repo string, names []string) ([]assetOutcome, error) {
	if c.assetJobs != nil {
		return c.sharedAssets(ctx, key, repo, names)
	}
	if len(names) > 1 && c.assetSlots != nil {
		if err := c.checkAssets(ctx, repo, names); err != nil {
			return nil, err
		}
	}
	return c.inlineAssets(ctx, key, repo, names), nil
}

// sharedAssets 把素材投进共享池并等待同一作品的结果，不中断其他作品的素材。
func (c Collector) sharedAssets(ctx context.Context, key scratch.RequestKey, repo string, names []string) ([]assetOutcome, error) {
	group := &assetGroup{names: names, outcomes: make([]assetOutcome, len(names)), taken: make([]atomic.Bool, len(names)), queued: time.Now()}
	group.pending.Add(len(names))
	// 取消时结清尚未开始的素材；已被线程领取的素材自行结束并交回计时结果。
	stop := context.AfterFunc(ctx, func() {
		elapsed := elapsedWithinBudget(ctx, group.queued, stageEnd(ctx))
		for i := range names {
			if group.taken[i].CompareAndSwap(false, true) {
				statsFrom(ctx).add("waitAssetQueue", elapsed)
				group.pending.Done()
			}
		}
	})
	defer stop()
send:
	for i := range names {
		select {
		case c.assetJobs <- assetJob{ctx: ctx, key: key, repo: repo, index: i, group: group}:
		case <-ctx.Done():
			break send
		}
	}
	group.pending.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return group.outcomes, nil
}

// inlineAssets 在作品内以固定并发处理素材，供不经过 RunRound 的直接调用使用。
func (c Collector) inlineAssets(ctx context.Context, key scratch.RequestKey, repo string, names []string) []assetOutcome {
	outcomes := make([]assetOutcome, len(names))
	next := make(chan int)
	var group sync.WaitGroup
	for range min(c.assetWorkerCount(), len(names)) {
		group.Go(func() {
			for i := range next {
				if err := ctx.Err(); err != nil {
					outcomes[i] = assetOutcome{name: names[i], err: err}
					continue
				}
				started := time.Now()
				object, missing, err := c.asset(ctx, key, repo, names[i], nil)
				if m, _ := ctx.Value(meterKey{}).(*meter); m != nil {
					m.workers.Add(int64(time.Since(started)))
				}
				outcomes[i] = assetOutcome{name: names[i], object: object, missing: missing, err: err}
			}
		})
	}
	for i := range names {
		next <- i
	}
	close(next)
	group.Wait()
	return outcomes
}

func takeAssetSlot(ctx context.Context, slots chan struct{}, stage string) error {
	if err := ctx.Err(); err != nil || slots == nil {
		return err
	}
	defer archiveTimer(ctx, stage)()
	select {
	case slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func releaseAssetSlot(slots chan struct{}) {
	if slots != nil {
		<-slots
	}
}

func (c Collector) asset(ctx context.Context, key scratch.RequestKey, repo, name string, expected *Object) (Object, archiveapi.MissingAssetReason, error) {
	digest := name[:32]
	if expected == nil && c.checkedAssets != nil {
		if object, found := c.checkedAssets[digest]; found {
			return object, "", nil
		}
	}
	// 按已保存摘要补传时，此次检查与获取属于发布重放；实际写入仍单独计时。
	if expected == nil {
		var end func()
		ctx, end = measure(ctx, "assets")
		defer end()
	}
	if c.checkedAssets == nil || expected != nil {
		if err := takeAssetSlot(ctx, c.checkSlots, "asset_check_wait"); err != nil {
			return Object{}, "", err
		}
		object, ok, err := c.Archive.Check(ctx, repo, "md5", digest)
		releaseAssetSlot(c.checkSlots)
		if err != nil || ok && (expected == nil || object == *expected) {
			return object, "", err
		}
	}
	if err := takeAssetSlot(ctx, c.bodySlots, "asset_buffer_wait"); err != nil {
		return Object{}, "", err
	}
	defer releaseAssetSlot(c.bodySlots)
	// 下载前一次性预留单个响应的上限，避免多个未知长度的下载互等剩余额度。
	// 校验通过后只保留实际正文大小，直到上传结束。
	reserved := c.Scratch.MaxBytes
	if c.bodyBytes != nil {
		stop := archiveTimer(ctx, "asset_bytes_wait")
		err := c.bodyBytes.Acquire(ctx, reserved)
		stop()
		if err != nil {
			return Object{}, "", err
		}
		defer func() { c.bodyBytes.Release(reserved) }()
	}
	type location struct {
		kind archiveapi.EndpointKind
		base string
	}
	var confirmed int
	var transient error
	reason := archiveapi.MissingAssetReasonMissing
	for _, loc := range []location{{archiveapi.EndpointAsset, c.Scratch.Endpoints.Asset}, {archiveapi.EndpointAssetBackup, c.Scratch.Endpoints.Backup}} {
		if err := takeAssetSlot(ctx, c.assetSlots, "asset_wait"); err != nil {
			return Object{}, "", err
		}
		stop := archiveTimer(ctx, "asset_download")
		out, err := c.Scratch.Get(scratch.WithMeasure(ctx, measure), key, loc.kind, name, strings.TrimRight(loc.base, "/")+"/"+name+"/get/", func(data []byte) scratch.Verdict {
			if fmt.Sprintf("%x", md5.Sum(data)) != digest || expected != nil && objectOf(data) != *expected {
				return scratch.VerdictHashMismatch
			}
			return ""
		})
		releaseAssetSlot(c.assetSlots)
		stop()
		if err != nil {
			return Object{}, "", err
		}
		// 临时故障不能当成"确认缺件"：继续试备用源，两侧都不成功时按任务重试。
		if failure := out.TransientFailure(); failure != nil {
			transient = failure
			continue
		}
		switch {
		case out.OK():
			if c.bodyBytes != nil {
				c.bodyBytes.Release(reserved - int64(len(out.Body)))
				reserved = int64(len(out.Body))
			}
			object := objectOf(out.Body)
			if err := takeAssetSlot(ctx, c.uploadSlots, "asset_put_wait"); err != nil {
				return Object{}, "", err
			}
			defer releaseAssetSlot(c.uploadSlots)
			return object, "", c.putFile(ctx, repo, name, object, digest, out.Body)
		case out.Verdict == scratch.VerdictHashMismatch:
			confirmed++
			reason = archiveapi.MissingAssetReasonBadHash
		case out.Status == http.StatusNotFound && out.Verdict == scratch.VerdictOK:
			confirmed++
		}
	}
	if transient != nil {
		return Object{}, "", transient
	}
	if confirmed == 2 {
		return Object{}, reason, nil
	}
	return Object{}, "", nil
}

func objectOf(data []byte) Object {
	return Object{SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Size: int64(len(data))}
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
		var project struct {
			Targets []sourceScratch.SB3Target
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
		} else {
			names = sourceScratch.SB3AssetNames(project.Targets)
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

type objectChecker interface {
	CheckObjects(context.Context, string, []archiveapi.ObjectQuery) (map[archiveapi.ObjectQuery]Object, error)
}

// 常驻执行器按作品批量核对。协商仅占查重位，命中项不再逐个排队。
func (c *Collector) checkAssets(ctx context.Context, repo string, names []string) error {
	a := c.Archive
	if measured, ok := a.(measuredArchive); ok {
		a = measured.Archive
	}
	checker, ok := a.(objectChecker)
	if !ok {
		return nil
	}
	seen := map[string]bool{}
	var queries []archiveapi.ObjectQuery
	for _, name := range names {
		digest := name[:32]
		if !seen[digest] {
			queries = append(queries, archiveapi.ObjectQuery{Algorithm: archivebase.HashAlgorithmMD5, Digest: digest})
			seen[digest] = true
		}
	}
	c.checkedAssets = map[string]Object{}
	for chunk := range slices.Chunk(queries, 256) {
		if err := takeAssetSlot(ctx, c.checkSlots, "asset_batch_wait"); err != nil {
			return err
		}
		checkCtx, end := measure(ctx, "assets")
		check := archiveTimer(ctx, "asset_batch_check")
		found, err := checker.CheckObjects(checkCtx, repo, chunk)
		check()
		end()
		releaseAssetSlot(c.checkSlots)
		if err != nil {
			return err
		}
		for query, object := range found {
			c.checkedAssets[query.Digest] = object
		}
	}
	return nil
}
