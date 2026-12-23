// Package executor contains the site-independent execution runtime. Handlers
// provide the site-specific work while the runtime owns idempotency, state and
// result persistence.
package executor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

var (
	ErrInvalidDispatch  = errors.New("invalid executor dispatch")
	ErrDispatchConflict = errors.New("dispatch identity conflicts with an existing run")
	ErrHandlerMissing   = errors.New("executor handler is not registered")
)

// RunState is the local execution state. Core owns the scheduler task state,
// while Executor persists this state so a repeated dispatch or a restart can be
// reconciled without running the handler twice.
type RunState string

const (
	RunAccepted  RunState = "accepted"
	RunRunning   RunState = "running"
	RunSucceeded RunState = "succeeded"
	RunFailed    RunState = "failed"
	RunCancelled RunState = "cancelled"
)

// Run is the immutable dispatch identity plus the latest durable report.
type Run struct {
	DispatchID        string          `json:"dispatch_id"`
	TaskID            string          `json:"task_id"`
	AttemptID         string          `json:"attempt_id"`
	TaskType          api.TaskType    `json:"task_type"`
	LeaseID           string          `json:"lease_id"`
	State             RunState        `json:"state"`
	Sequence          int64           `json:"sequence"`
	Checkpoint        json.RawMessage `json:"checkpoint,omitempty"`
	CheckpointVersion int64           `json:"checkpoint_version"`
	Result            Result          `json:"result,omitempty"`
	Error             string          `json:"error,omitempty"`
	CreatedAt         time.Time       `json:"created_at"`
	UpdatedAt         time.Time       `json:"updated_at"`
}

// Result contains execution facts. It deliberately has no business value. A
// submitting application's value model evaluates Facts after reading ResultRef.
type Result struct {
	Facts             json.RawMessage    `json:"facts,omitempty"`
	ResultRef         string             `json:"result_ref,omitempty"`
	ActualUsage       api.ResourceVector `json:"actual_usage,omitempty"`
	ActualDurationMS  int64              `json:"actual_duration_ms,omitempty"`
	Checkpoint        json.RawMessage    `json:"checkpoint,omitempty"`
	CheckpointVersion int64              `json:"checkpoint_version,omitempty"`
}

// Handler executes one task type. The request contains the latest checkpoint
// saved for this dispatch, so a handler can resume after an Executor restart.
type Handler interface {
	Type() api.TaskType
	Execute(context.Context, api.Dispatch) (Result, error)
}

// Store is the persistence boundary for the runtime. A PostgreSQL adapter can
// implement the same interface without changing handlers or HTTP endpoints.
type Store interface {
	Begin(context.Context, api.Dispatch, time.Time) (Run, bool, error)
	Update(context.Context, Run) error
	Get(context.Context, string) (Run, bool, error)
	FindResult(context.Context, string) (Run, bool, error)
}

// MemoryStore is useful for tests and for the first in-process runtime. Its
// idempotency behavior matches the durable store contract.
type MemoryStore struct {
	mu   sync.Mutex
	runs map[string]Run
}

func NewMemoryStore() *MemoryStore { return &MemoryStore{runs: make(map[string]Run)} }

func (s *MemoryStore) Begin(_ context.Context, dispatch api.Dispatch, now time.Time) (Run, bool, error) {
	if s == nil {
		return Run{}, false, errors.New("nil executor store")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if old, ok := s.runs[dispatch.DispatchID]; ok {
		if old.TaskID != dispatch.TaskID || old.AttemptID != dispatch.AttemptID || old.LeaseID != dispatch.LeaseID {
			return Run{}, false, fmt.Errorf("%w: %s", ErrDispatchConflict, dispatch.DispatchID)
		}
		return old, true, nil
	}
	run := Run{
		DispatchID:        dispatch.DispatchID,
		TaskID:            dispatch.TaskID,
		AttemptID:         dispatch.AttemptID,
		TaskType:          api.TaskType(dispatch.TaskType),
		LeaseID:           dispatch.LeaseID,
		State:             RunAccepted,
		Checkpoint:        append(json.RawMessage(nil), dispatch.Checkpoint...),
		CheckpointVersion: dispatch.CheckpointVersion,
		CreatedAt:         now,
		UpdatedAt:         now,
	}
	s.runs[run.DispatchID] = run
	return run, false, nil
}

func (s *MemoryStore) Update(_ context.Context, run Run) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.runs[run.DispatchID]; !ok {
		return fmt.Errorf("unknown dispatch %s", run.DispatchID)
	}
	s.runs[run.DispatchID] = run
	return nil
}

func (s *MemoryStore) Get(_ context.Context, dispatchID string) (Run, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	run, ok := s.runs[dispatchID]
	return run, ok, nil
}

func (s *MemoryStore) FindResult(_ context.Context, resultRef string) (Run, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, run := range s.runs {
		if run.Result.ResultRef == resultRef {
			return run, true, nil
		}
	}
	return Run{}, false, nil
}

// Runtime applies the common execution lifecycle around registered handlers.
type Runtime struct {
	Store    Store
	Handlers map[api.TaskType]Handler
	Now      func() time.Time
}

func (r *Runtime) Execute(ctx context.Context, dispatch api.Dispatch) (Run, error) {
	if err := validateDispatch(dispatch); err != nil {
		return Run{}, err
	}
	if r == nil || r.Store == nil {
		return Run{}, errors.New("executor runtime has no store")
	}
	now := time.Now
	if r.Now != nil {
		now = r.Now
	}
	run, reused, err := r.Store.Begin(ctx, dispatch, now())
	if err != nil || reused {
		return run, err
	}
	handler := r.Handlers[api.TaskType(dispatch.TaskType)]
	if handler == nil {
		run.State = RunFailed
		run.Error = ErrHandlerMissing.Error()
		run.Sequence++
		run.UpdatedAt = now()
		return run, errors.Join(ErrHandlerMissing, r.Store.Update(ctx, run))
	}
	run.State = RunRunning
	run.Sequence++
	run.UpdatedAt = now()
	if err := r.Store.Update(ctx, run); err != nil {
		return Run{}, err
	}
	started := now()
	result, err := handler.Execute(ctx, dispatch)
	run.UpdatedAt = now()
	run.Sequence++
	run.Result = result
	if result.Checkpoint != nil {
		run.Checkpoint = append(json.RawMessage(nil), result.Checkpoint...)
		run.CheckpointVersion = result.CheckpointVersion
	}
	if result.ActualDurationMS == 0 {
		run.Result.ActualDurationMS = now().Sub(started).Milliseconds()
	}
	if err != nil {
		run.State = RunFailed
		run.Error = err.Error()
	} else {
		run.State = RunSucceeded
	}
	if saveErr := r.Store.Update(ctx, run); saveErr != nil {
		return Run{}, saveErr
	}
	return run, err
}

func validateDispatch(dispatch api.Dispatch) error {
	if dispatch.DispatchID == "" || dispatch.TaskID == "" || dispatch.AttemptID == "" || dispatch.LeaseID == "" || !api.TaskType(dispatch.TaskType).Valid() {
		return ErrInvalidDispatch
	}
	if dispatch.Payload == nil || !json.Valid(dispatch.Payload) {
		return ErrInvalidDispatch
	}
	return nil
}
