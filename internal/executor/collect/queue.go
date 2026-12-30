package collect

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/executor/plan"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

var errQueueFull = errors.New("collection queue full")

type ProjectTask struct {
	ProjectID int64
	Metadata  *scratch.CheckedScratchMetadata
	// deadline 是单作品时间预算的截止时间，零值表示不限制。
	deadline time.Time
	stats    *stageStats
}

// readyProject 在检查和下载队列之间按值传递状态。
type readyProject struct {
	ProjectTask
	state  ProjectState
	reason plan.Reason
}

type taskKey struct {
	run     uuid.UUID
	project int64
}

type queuedTask struct {
	key  taskKey
	task readyProject
}

type projectQueue struct {
	mu           sync.Mutex
	active       map[taskKey]struct{}
	jobs         chan queuedTask
	space        chan struct{}
	started      bool
	closed       bool
	taskStatuses func(context.Context, uuid.UUID, []int64) (map[int64]archiveapi.CollectionResultStatus, error)
}

// newProjectQueue 的容量按作品数计算。排队期间每个作品仍引用 Files 和 Assets 切片，内存占用随文件和素材数量增加。
func newProjectQueue(capacity int, statuses func(context.Context, uuid.UUID, []int64) (map[int64]archiveapi.CollectionResultStatus, error)) *projectQueue {
	return &projectQueue{active: make(map[taskKey]struct{}), jobs: make(chan queuedTask, capacity), space: make(chan struct{}, 1), taskStatuses: statuses}
}

func (q *projectQueue) submitBatch(ctx context.Context, run uuid.UUID, tasks []readyProject) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if q.closed {
		return errors.New("collection queue closed")
	}
	batch := make([]queuedTask, 0, len(tasks))
	ids := make([]int64, 0, len(tasks))
	seen := make(map[taskKey]struct{}, len(tasks))
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := taskKey{run, task.ProjectID}
		if _, found := q.active[key]; found {
			continue
		}
		if _, found := seen[key]; found {
			continue
		}
		seen[key] = struct{}{}
		batch = append(batch, queuedTask{key, task})
		ids = append(ids, task.ProjectID)
	}
	if len(ids) == 0 {
		return ctx.Err()
	}
	statuses, err := q.taskStatuses(ctx, run, ids)
	if err != nil {
		return err
	}
	ready := batch[:0]
	for _, job := range batch {
		switch statuses[job.key.project] {
		case archiveapi.CollectionResultComplete, archiveapi.CollectionResultPartial, archiveapi.CollectionResultInaccessible, archiveapi.CollectionResultFailed:
			continue
		case archiveapi.CollectionResultCollecting:
			ready = append(ready, job)
		default:
			return errors.New("project task has not been claimed")
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// 先核对去重后整批容量，拒绝时不留下部分队列状态。
	if len(ready) > cap(q.jobs)-len(q.jobs) {
		return errQueueFull
	}
	for _, job := range ready {
		q.active[job.key] = struct{}{}
		q.jobs <- job
	}
	return nil
}

// run 由单轮采集入口调用，分别通过回调领取和处理任务。业务发布由处理回调负责。
func (q *projectQueue) run(ctx context.Context, run uuid.UUID, workers int,
	claim func(context.Context, uuid.UUID, int) ([]readyProject, error),
	process func(context.Context, uuid.UUID, readyProject) error,
) error {
	if workers <= 0 || cap(q.jobs) == 0 {
		return errors.New("positive worker count and queue capacity required")
	}
	q.mu.Lock()
	if q.started {
		q.mu.Unlock()
		return errors.New("collection queue already started")
	}
	q.started = true
	q.mu.Unlock()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var group sync.WaitGroup
	for range workers {
		group.Go(func() {
			for job := range q.jobs {
				if ctx.Err() != nil {
					return
				}
				select {
				case q.space <- struct{}{}:
				default:
				}
				err := process(ctx, job.key.run, job.task)
				if err != nil {
					cancel(err)
					return
				}
				q.mu.Lock()
				delete(q.active, job.key)
				q.mu.Unlock()
			}
		})
	}
	err := q.dispatch(ctx, run, claim)
	if err != nil {
		cancel(err)
	}
	q.mu.Lock()
	q.closed = true
	close(q.jobs)
	q.mu.Unlock()
	group.Wait()
	return context.Cause(ctx)
}

func (q *projectQueue) dispatch(ctx context.Context, run uuid.UUID, claim func(context.Context, uuid.UUID, int) ([]readyProject, error)) error {
	for ctx.Err() == nil {
		free := cap(q.jobs) - len(q.jobs)
		if free == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-q.space:
			}
			continue
		}
		tasks, err := claim(ctx, run, free)
		if err != nil || len(tasks) == 0 {
			return err
		}
		for {
			err = q.submitBatch(ctx, run, tasks)
			if !errors.Is(err, errQueueFull) {
				if err != nil {
					return err
				}
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-q.space:
			}
		}
	}
	return ctx.Err()
}
