package collect

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/executor/upstream"
	"golang.org/x/sync/semaphore"
)

type Catalog interface {
	Publish(context.Context, int64, string, json.RawMessage) (archiveapi.Receipt, error)
}

type Worker struct {
	Works             workAPI
	pg                Postgres
	catalog           Catalog
	scratch           upstream.Scratch
	discussionArchive discussionArchive
	archiveStats      archiveWindow
	ProjectBudget     time.Duration
	Checkers          int
	refreshSlots      chan struct{}
	sourceSlots       chan struct{}
	AssetBufferBytes  int64
	sourceBytes       *semaphore.Weighted
}

// The executor buffers source bytes only. Asset bodies stay in Kodo.
func (w *Worker) ApplyExecutorLimits(budget time.Duration, sources int) {
	w.refreshSlots = make(chan struct{}, max(0, w.Checkers))
	w.ProjectBudget = budget
	w.sourceSlots = make(chan struct{}, max(1, sources))
	w.sourceBytes = nil
	if w.AssetBufferBytes > 0 {
		w.sourceBytes = semaphore.NewWeighted(w.AssetBufferBytes)
	}
}

func (w *Worker) sourceBudget(ctx context.Context) (func(), error) {
	if w.sourceSlots == nil {
		return func() {}, nil
	}
	select {
	case w.sourceSlots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	size := w.scratch.MaxBytes
	if w.sourceBytes != nil {
		if err := w.sourceBytes.Acquire(ctx, size); err != nil {
			<-w.sourceSlots
			return nil, err
		}
	}
	return func() {
		if w.sourceBytes != nil {
			w.sourceBytes.Release(size)
		}
		<-w.sourceSlots
	}, nil
}

func NewWorker(db *sql.DB, client upstream.Config, discussion discussionArchive, publications Catalog) *Worker {
	w := &Worker{pg: Postgres{DB: db, audits: &auditQueue{db: db}}, discussionArchive: discussion, catalog: publications}
	if c, ok := publications.(archiveapi.Client); ok {
		w.Works = archiveapi.WorkClient{RepositoryClient: c.Repository}
	}
	w.scratch = upstream.New(client, w.pg.Audit)
	w.scratch.RecordThrottle = w.pg.RecordThrottle
	return w
}

var errProjectBudgetExceeded = errors.New("project time budget exceeded")

// projectDeadline 返回本次领取的任务的时间预算截止时间，零值表示不限制。
func (c *Worker) projectDeadline() time.Time {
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
