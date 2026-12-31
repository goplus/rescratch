// Package handler 将 Scratch 任务的派发参数校验后交给对应的采集操作。
package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	contract "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
)

var (
	// ErrOperationUnavailable 表示已识别任务类型，但站点尚未提供对应的采集操作。
	ErrOperationUnavailable = errors.New("executor operation is unavailable")
	// ErrInvalidPayload 表示参数解码或字段校验失败。调用方可继续检查原始错误。
	ErrInvalidPayload = errors.New("invalid executor task payload")
	// ErrMissingResultRef 表示操作声称成功，却没有提供可供发现侧读取的逐项结果引用。
	ErrMissingResultRef = fmt.Errorf("%w: missing result_ref", executor.ErrInvalidResult)
)

// Operations 由站点适配器注入。每次只执行当前操作，后续任务和实际收益由发现侧决定。
// 操作应响应上下文取消，按阶段保存进度，成功时返回已保存结果的稳定引用。
type Operations struct {
	Batch    func(context.Context, api.TaskType, []contract.BatchItem, executor.Progress) (executor.Result, error)
	Collect  func(context.Context, AssetCollectPayload, executor.Progress) (executor.Result, error)
	Metadata func(context.Context, ProjectMetadataPayload, executor.Progress) (executor.Result, error) // 按区间或编号列表检查元数据
	Archive  func(context.Context, ProjectArchivePayload, executor.Progress) (executor.Result, error)  // 归档指定观察或版本对应的内容
	Comments func(context.Context, CommentsPagePayload, executor.Progress) (executor.Result, error)    // 读取一页主评论
	Repair   func(context.Context, AssetRepairPayload, executor.Progress) (executor.Result, error)     // 修复指定版本的一份素材
}

// Registry 按带版本的任务类型注册处理器。缺少操作时保留路由，执行时明确报错。
func Registry(operations Operations) map[api.TaskType]executor.Handler {
	return map[api.TaskType]executor.Handler{
		api.ProjectMetadata: operationHandler[ProjectMetadataPayload]{taskType: api.ProjectMetadata, batch: operations.Batch, operation: operations.Metadata},
		api.ProjectArchive:  operationHandler[ProjectArchivePayload]{taskType: api.ProjectArchive, batch: operations.Batch, operation: operations.Archive},
		api.CommentsPage:    operationHandler[CommentsPagePayload]{taskType: api.CommentsPage, batch: operations.Batch, operation: operations.Comments},
		api.AssetCollect:    operationHandler[AssetCollectPayload]{taskType: api.AssetCollect, batch: operations.Batch, operation: operations.Collect},
		api.AssetRepair:     operationHandler[AssetRepairPayload]{taskType: api.AssetRepair, batch: operations.Batch, operation: operations.Repair},
	}
}

// 在注册时约束每种参数都必须有校验规则，避免新增任务时漏掉校验。
type taskPayload interface{ Validate() error }

type operationHandler[P taskPayload] struct {
	batch     func(context.Context, api.TaskType, []contract.BatchItem, executor.Progress) (executor.Result, error)
	taskType  api.TaskType
	operation func(context.Context, P, executor.Progress) (executor.Result, error)
}

func (h operationHandler[P]) Type() api.TaskType { return h.taskType }

func (h operationHandler[P]) Execute(ctx context.Context, dispatch api.Dispatch, progress executor.Progress) (executor.Result, error) {
	if h.operation == nil {
		return executor.Result{}, ErrOperationUnavailable
	}
	// 单独调用处理器时也要遵守任务和租约的时限。父上下文更早取消时同样生效。
	limit := dispatch.LeaseExpiresAt
	if dispatch.Deadline != nil && (limit == nil || dispatch.Deadline.Before(*limit)) {
		limit = dispatch.Deadline
	}
	if limit != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, *limit)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return executor.Result{}, err
	}
	// 运行时已填入最近一次保存的进度。直接执行新尝试时，从派发补齐断点，
	// 保留已有的阶段事实、累计用量和保存回调。
	if progress.Previous.Checkpoint == nil && dispatch.Checkpoint != nil {
		progress.Previous.Checkpoint = bytes.Clone(dispatch.Checkpoint)
		progress.Previous.CheckpointVersion = dispatch.CheckpointVersion
	}
	if err := ctx.Err(); err != nil {
		return executor.Result{}, err
	}
	var envelope struct{ Batch json.RawMessage }
	if h.batch != nil && json.Unmarshal(dispatch.Payload, &envelope) == nil && envelope.Batch != nil {
		var p batchPayload
		if err := decodePayload(dispatch.Payload, &p); err != nil || p.kind() != h.taskType {
			return executor.Result{}, ErrInvalidPayload
		}
		r, err := h.batch(ctx, h.taskType, p.Batch, progress)
		return checkedResult(ctx, r, err)
	}
	var payload P
	// 单件采集与旧列表共用同一个操作和 ID 校验。
	if metadata, ok := any(&payload).(*ProjectMetadataPayload); ok {
		var fields map[string]json.RawMessage
		if json.Unmarshal(dispatch.Payload, &fields) == nil && fields["project_id"] != nil {
			var id contract.ProjectID
			if len(fields) != 1 || json.Unmarshal(fields["project_id"], &id) != nil {
				return executor.Result{}, fmt.Errorf("%w for %s: invalid project_id", ErrInvalidPayload, h.taskType)
			}
			metadata.ProjectIDs = []contract.ProjectID{id}
			if err := metadata.Validate(); err != nil {
				return executor.Result{}, fmt.Errorf("%w for %s: %w", ErrInvalidPayload, h.taskType, err)
			}
			result, err := h.operation(ctx, payload, progress)
			return checkedResult(ctx, result, err)
		}
	}
	if err := decodePayload(dispatch.Payload, &payload); err != nil {
		return executor.Result{}, fmt.Errorf("%w for %s: %w", ErrInvalidPayload, h.taskType, err)
	}
	result, err := h.operation(ctx, payload, progress)
	return checkedResult(ctx, result, err)
}
func checkedResult(ctx context.Context, result executor.Result, err error) (executor.Result, error) {
	if err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	// 失败时也返回有效用量和断点，避免结算漏记或恢复时重复采集。
	if strings.TrimSpace(result.ResultRef) == "" {
		result.ResultRef = ""
		return result, ErrMissingResultRef
	}
	return result, nil
}

// 一个派发只能包含一个完整的参数对象。尾部允许空白，其他内容须区分多值与语法错误。
func decodePayload[P taskPayload](data []byte, payload *P) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(payload); err != nil {
		return err
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		if err == nil {
			return errors.New("multiple JSON values")
		}
		return fmt.Errorf("trailing data: %w", err)
	}
	return (*payload).Validate()
}
