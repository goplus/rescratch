package postgres

import (
	"context"
	"errors"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"math"
)

const ReportBatchSize = 8

type amounts struct{ release, charge int64 }
type deltas map[string]amounts

func (m deltas) add(id string, release, charge int64) {
	v := m[id]
	if release > math.MaxInt64-v.release {
		v.release = -1
	} else {
		v.release += release
	}
	v.charge += charge
	m[id] = v
}

type settlement struct {
	state           scheduler.SchedulerState
	pools           map[string]scheduler.ResourcePool
	groups, charges deltas
	events          []event
	samples         map[sampleKey]correction
}

func (c *Core) AcceptFinalBatch(ctx context.Context, id string, reports []api.ExecutionReport) error {
	if id == "" || len(reports) == 0 || len(reports) > ReportBatchSize {
		return ErrInvalidReport
	}
	for _, r := range reports {
		if !terminal(r.State) {
			return ErrInvalidReport
		}
		if err := validateReport(r); err != nil {
			return err
		}
		if err := c.applyReport(ctx, r, id); err != nil && !errors.Is(err, errPushDuplicate) {
			return err
		}
	}
	return nil
}
func (c *Core) commitReports(ctx context.Context, reports []api.ExecutionReport, executorID string, _ api.PushState) error {
	for _, r := range reports {
		if err := validateReport(r); err != nil {
			return err
		}
		if err := c.applyReport(ctx, r, executorID); err != nil {
			return err
		}
	}
	return nil
}
