package collect

import (
	"context"

	"github.com/google/uuid"
)

type stateFunc func(context.Context, int64) (ProjectState, error)

func (f stateFunc) State(ctx context.Context, id int64) (ProjectState, error) { return f(ctx, id) }

type publishFunc func(context.Context, uuid.UUID, int64, Result) error

func (f publishFunc) Publish(ctx context.Context, run uuid.UUID, id int64, r Result) error {
	return f(ctx, run, id, r)
}

type setPhaseFunc func(context.Context, uuid.UUID, int64, string) error

func (f setPhaseFunc) SetPhase(ctx context.Context, run uuid.UUID, id int64, phase string) error {
	return f(ctx, run, id, phase)
}
