package executor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"maps"
	"strings"
	"sync"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// Store 的读写结果均为独立快照。实现须在同一临界区或事务内检查身份和版本。
type Store interface {
	// Begin 首次创建受理记录时返回 false，重复派发返回原记录和 true。
	// 同一派发编号下的任务、尝试、类型、租约、时限或参数不一致时返回 ErrDispatchConflict。
	Begin(context.Context, api.Dispatch, time.Time) (Run, bool, error)
	// Update 仅在当前序号等于预期值时写入下一条记录。禁止身份变更、进度回退及改写终态。
	Update(ctx context.Context, next Run, expectedSequence int64) error
	// Get 按派发编号查询，未找到返回 false，不创建记录。
	Get(context.Context, string) (Run, bool, error)
	// FindResult 只返回终态引用。引用重复时按完成时间、派发编号降序取首条。
	FindResult(context.Context, string) (Run, bool, error)
}

// MemoryStore 只用于测试和短时联调。记录不淘汰，进程退出即丢失。
type MemoryStore struct {
	mu   sync.Mutex
	runs map[string]Run
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{runs: make(map[string]Run)}
}

func validateDispatch(d api.Dispatch) error {
	for _, field := range []string{d.DispatchID, d.TaskID, d.AttemptID, d.LeaseID, d.TaskType} {
		if strings.TrimSpace(field) == "" {
			return ErrInvalidDispatch
		}
	}
	if !validJSON(d.Payload) || !validCheckpoint(d.Checkpoint, d.CheckpointVersion) {
		return ErrInvalidDispatch
	}
	return nil
}

// 对象键排序，保留数字字面量，避免大整数经过浮点数后丢失精度。
func payloadDigest(payload json.RawMessage) [32]byte {
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber()
	var value any
	// 调用前已校验 JSON 语法。
	_ = dec.Decode(&value)
	data, _ := json.Marshal(value)
	return sha256.Sum256(data)
}

func sameTime(a, b *time.Time) bool {
	return a == b || a != nil && b != nil && a.Equal(*b)
}

func (r Run) matches(d api.Dispatch) bool {
	return r.SessionID == d.SessionID && r.DispatchID == d.DispatchID && r.TaskID == d.TaskID && r.AttemptID == d.AttemptID &&
		r.TaskType == api.TaskType(d.TaskType) && r.LeaseID == d.LeaseID &&
		sameTime(r.Deadline, d.Deadline) && sameTime(r.LeaseExpiresAt, d.LeaseExpiresAt) &&
		r.PayloadDigest == payloadDigest(d.Payload)
}

func (s *MemoryStore) Begin(ctx context.Context, d api.Dispatch, now time.Time) (Run, bool, error) {
	if s == nil {
		return Run{}, false, ErrStoreUnavailable
	}
	if err := validateDispatch(d); err != nil {
		return Run{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Run{}, false, err
	}
	if old, ok := s.runs[d.DispatchID]; ok {
		if !old.matches(d) {
			return Run{}, false, ErrDispatchConflict
		}
		return old.clone(), true, nil
	}
	if expired(now, d.Deadline, d.LeaseExpiresAt) {
		return Run{}, false, ErrDispatchExpired
	}
	run := accepted(d, now)
	s.runs[run.DispatchID] = run.clone()
	return run, false, nil
}

func accepted(d api.Dispatch, now time.Time) Run {
	return Run{
		SessionID:         d.SessionID,
		DispatchID:        d.DispatchID,
		TaskID:            d.TaskID,
		AttemptID:         d.AttemptID,
		TaskType:          api.TaskType(d.TaskType),
		LeaseID:           d.LeaseID,
		PayloadDigest:     payloadDigest(d.Payload),
		Deadline:          copyPtr(d.Deadline),
		LeaseExpiresAt:    copyPtr(d.LeaseExpiresAt),
		State:             RunAccepted,
		Sequence:          1,
		Checkpoint:        bytes.Clone(d.Checkpoint),
		CheckpointVersion: d.CheckpointVersion,
		CreatedAt:         now,
		UpdatedAt:         now,
	}
}

func (s *MemoryStore) Update(ctx context.Context, next Run, expectedSequence int64) error {
	if s == nil {
		return ErrStoreUnavailable
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	old, ok := s.runs[next.DispatchID]
	if !ok {
		return ErrStaleRun
	}
	if err := checkUpdate(old, next, expectedSequence); err != nil {
		return err
	}
	s.runs[next.DispatchID] = next.clone()
	return nil
}

func checkUpdate(old, next Run, expectedSequence int64) error {
	if old.State.terminal() || old.Sequence != expectedSequence || next.Sequence != old.Sequence+1 ||
		next.Sequence <= 0 || (next.State != RunRunning && !(old.State == RunRunning && next.State.terminal())) {
		return ErrStaleRun
	}
	if old.SessionID != next.SessionID || old.DispatchID != next.DispatchID || old.TaskID != next.TaskID || old.AttemptID != next.AttemptID || old.TaskType != next.TaskType ||
		old.LeaseID != next.LeaseID || old.PayloadDigest != next.PayloadDigest || !old.CreatedAt.Equal(next.CreatedAt) ||
		!sameTime(old.Deadline, next.Deadline) || !sameTime(old.LeaseExpiresAt, next.LeaseExpiresAt) {
		return ErrDispatchConflict
	}
	if !validProgress(old, next) {
		return ErrInvalidResult
	}
	return nil
}

func (s *MemoryStore) Get(ctx context.Context, dispatchID string) (Run, bool, error) {
	if s == nil {
		return Run{}, false, ErrStoreUnavailable
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Run{}, false, err
	}
	run, ok := s.runs[dispatchID]
	return run.clone(), ok, nil
}

func (s *MemoryStore) FindResult(ctx context.Context, ref string) (Run, bool, error) {
	if s == nil {
		return Run{}, false, ErrStoreUnavailable
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Run{}, false, err
	}
	if strings.TrimSpace(ref) == "" {
		return Run{}, false, nil
	}
	var latest Run
	for _, run := range s.runs {
		if !run.State.terminal() || run.Result.ResultRef != ref {
			continue
		}
		if latest.DispatchID == "" || run.UpdatedAt.After(latest.UpdatedAt) ||
			(run.UpdatedAt.Equal(latest.UpdatedAt) && run.DispatchID > latest.DispatchID) {
			latest = run
		}
	}
	return latest.clone(), latest.DispatchID != "", nil
}

func copyPtr[T any](v *T) *T {
	if v == nil {
		return nil
	}
	return new(*v)
}

func (r Run) clone() Run {
	r.Checkpoint = bytes.Clone(r.Checkpoint)
	r.Result = r.Result.clone()
	r.Deadline = copyPtr(r.Deadline)
	r.RetryAt = copyPtr(r.RetryAt)
	r.LeaseExpiresAt = copyPtr(r.LeaseExpiresAt)
	return r
}

func (r Result) clone() Result {
	r.Facts = bytes.Clone(r.Facts)
	r.Checkpoint = bytes.Clone(r.Checkpoint)
	r.ActualUsage = maps.Clone(r.ActualUsage)
	r.ActualDurationMS = copyPtr(r.ActualDurationMS)
	return r
}
