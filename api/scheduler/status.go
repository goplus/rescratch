package schedulerapi

import (
	"encoding/json"
	"errors"
)

// AttemptStatus 与 scheduler.task_attempts 的状态约束一致。
type AttemptStatus string

const (
	AttemptCreated   AttemptStatus = "created"
	AttemptUnknown   AttemptStatus = "unknown"
	AttemptAccepted  AttemptStatus = "accepted"
	AttemptRunning   AttemptStatus = "running"
	AttemptSucceeded AttemptStatus = "succeeded"
	AttemptFailed    AttemptStatus = "failed"
	AttemptCancelled AttemptStatus = "cancelled"
	AttemptExpired   AttemptStatus = "expired"
)

// Reportable 只允许执行器上报受理、运行和执行终态。其余状态由 Core 维护。
func (s AttemptStatus) Reportable() bool {
	return s == AttemptAccepted || s == AttemptRunning || s == AttemptSucceeded || s == AttemptFailed || s == AttemptCancelled
}

type ExecutorStatus string

const (
	ExecutorReady     ExecutorStatus = "ready"
	ExecutorBusy      ExecutorStatus = "busy"
	ExecutorDraining  ExecutorStatus = "draining"
	ExecutorUnhealthy ExecutorStatus = "unhealthy"
)

func (s ExecutorStatus) Valid() bool {
	return s == ExecutorReady || s == ExecutorBusy || s == ExecutorDraining || s == ExecutorUnhealthy
}

func (r *ExecutionReport) UnmarshalJSON(data []byte) error {
	type wire ExecutionReport
	var v wire
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	if !v.State.Reportable() {
		return errors.New("invalid execution report state")
	}
	*r = ExecutionReport(v)
	return nil
}

// 每次都从空快照解码，复用对象时不能让上一轮的读数填补本次缺测。
func (h *ExecutorSnapshot) UnmarshalJSON(data []byte) error {
	type wire ExecutorSnapshot
	var v wire
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	if !v.State.Valid() {
		return errors.New("invalid executor state")
	}
	*h = ExecutorSnapshot(v)
	return nil
}
