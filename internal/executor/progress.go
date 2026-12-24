package executor

import (
	"bytes"
	"encoding/json"
	"math/big"
	"time"
)

func validJSON(data json.RawMessage) bool {
	return json.Valid(data) && !bytes.Equal(bytes.TrimSpace(data), []byte("null"))
}

func validCheckpoint(data json.RawMessage, version int64) bool {
	return data == nil && version == 0 || version > 0 && validJSON(data)
}

// 同版本按 JSON 内容比较，忽略对象键顺序、空白和等值数字的表示差异。
func sameCheckpoint(a, b json.RawMessage) bool {
	if bytes.Equal(a, b) {
		return true
	}
	decode := func(data []byte) any {
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		var v any
		_ = dec.Decode(&v)
		return v
	}
	return sameValue(decode(a), decode(b))
}

func sameValue(a, b any) bool {
	switch x := a.(type) {
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for key, v := range x {
			if w, found := y[key]; !found || !sameValue(v, w) {
				return false
			}
		}
		return true
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !sameValue(x[i], y[i]) {
				return false
			}
		}
		return true
	case json.Number:
		y, ok := b.(json.Number)
		if !ok || x == y {
			return ok
		}
		left, ok1 := new(big.Rat).SetString(string(x))
		right, ok2 := new(big.Rat).SetString(string(y))
		return ok1 && ok2 && left.Cmp(right) == 0
	default:
		return a == b
	}
}

// advance 合并一次阶段提交。未返回的断点和累计量沿用已确认值，不能用空明细清除断点。
func (r Run) advance(result Result, now time.Time) (Run, error) {
	next := r
	next.Sequence++
	next.UpdatedAt = now
	next.Result = result.clone()
	if result.Checkpoint != nil || result.CheckpointVersion != 0 {
		next.Checkpoint = bytes.Clone(result.Checkpoint)
		next.CheckpointVersion = result.CheckpointVersion
	} else {
		next.Result.Checkpoint = bytes.Clone(r.Checkpoint)
		next.Result.CheckpointVersion = r.CheckpointVersion
	}
	if result.ActualUsage == nil {
		next.Result.ActualUsage = r.Result.ActualUsage
	}
	if result.ActualDurationMS == nil {
		next.Result.ActualDurationMS = r.Result.ActualDurationMS
	}
	if !validProgress(r, next) {
		return Run{}, ErrInvalidResult
	}
	return next, nil
}

// 与 Core 的 reportBaseline 对齐，已有资源维度不能消失，累计读数不能下降。
func validProgress(old, next Run) bool {
	result := next.Result
	if result.ActualUsage.Validate() != nil || (result.Facts != nil && !json.Valid(result.Facts)) ||
		(result.ActualDurationMS != nil && *result.ActualDurationMS < 0) {
		return false
	}
	if prev := old.Result.ActualDurationMS; prev != nil && (result.ActualDurationMS == nil || *result.ActualDurationMS < *prev) {
		return false
	}
	for key, n := range old.Result.ActualUsage {
		if value, ok := result.ActualUsage[key]; !ok || value < n {
			return false
		}
	}
	if !validCheckpoint(next.Checkpoint, next.CheckpointVersion) || next.CheckpointVersion < old.CheckpointVersion ||
		(next.CheckpointVersion == old.CheckpointVersion && !sameCheckpoint(next.Checkpoint, old.Checkpoint)) {
		return false
	}
	return result.Checkpoint == nil && result.CheckpointVersion == 0 ||
		result.CheckpointVersion == next.CheckpointVersion && bytes.Equal(result.Checkpoint, next.Checkpoint)
}
