// Package handler adapts site-specific operations to the common Executor
// Handler contract. It keeps task payload validation at the Executor boundary
// while leaving business value evaluation to the submitting application.
package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
)

var ErrOperationUnavailable = errors.New("executor operation is unavailable")

type ProjectMetadataPayload struct {
	ProjectID int64 `json:"project_id"`
}

type ProjectArchivePayload struct {
	ProjectID      int64  `json:"project_id"`
	ObservationRef string `json:"observation_ref,omitempty"`
	VersionID      string `json:"version_id,omitempty"`
}

type CommentsPagePayload struct {
	ProjectID int64  `json:"project_id"`
	Username  string `json:"username"`
	Cursor    string `json:"cursor,omitempty"`
	Offset    int    `json:"offset,omitempty"`
	PageSize  int    `json:"page_size,omitempty"`
}

type AssetRepairPayload struct {
	ProjectID int64  `json:"project_id"`
	AssetKey  string `json:"asset_key"`
	Digest    string `json:"digest,omitempty"`
}

// Operations are supplied by the site adapter. Each operation returns facts
// and a result reference, never an application-specific actual value.
type Operations struct {
	Metadata func(context.Context, ProjectMetadataPayload) (executor.Result, error)
	Archive  func(context.Context, ProjectArchivePayload) (executor.Result, error)
	Comments func(context.Context, CommentsPagePayload) (executor.Result, error)
	Repair   func(context.Context, AssetRepairPayload) (executor.Result, error)
}

func Registry(operations Operations) map[api.TaskType]executor.Handler {
	return map[api.TaskType]executor.Handler{
		api.ProjectMetadata: operationHandler[ProjectMetadataPayload]{taskType: api.ProjectMetadata, operation: operations.Metadata},
		api.ProjectArchive:  operationHandler[ProjectArchivePayload]{taskType: api.ProjectArchive, operation: operations.Archive},
		api.CommentsPage:    operationHandler[CommentsPagePayload]{taskType: api.CommentsPage, operation: operations.Comments},
		api.AssetRepair:     operationHandler[AssetRepairPayload]{taskType: api.AssetRepair, operation: operations.Repair},
	}
}

type operationHandler[P any] struct {
	taskType  api.TaskType
	operation func(context.Context, P) (executor.Result, error)
}

func (h operationHandler[P]) Type() api.TaskType { return h.taskType }

func (h operationHandler[P]) Execute(ctx context.Context, dispatch api.Dispatch) (executor.Result, error) {
	if h.operation == nil {
		return executor.Result{}, ErrOperationUnavailable
	}
	var payload P
	decoder := json.NewDecoder(bytes.NewReader(dispatch.Payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil || decoder.Decode(new(any)) == nil {
		return executor.Result{}, errors.New("invalid executor task payload")
	}
	if err := validatePayload(payload); err != nil {
		return executor.Result{}, err
	}
	return h.operation(ctx, payload)
}

func validatePayload(payload any) error {
	switch p := payload.(type) {
	case ProjectMetadataPayload:
		if p.ProjectID <= 0 {
			return errors.New("project_id must be positive")
		}
	case ProjectArchivePayload:
		if p.ProjectID <= 0 {
			return errors.New("project_id must be positive")
		}
	case CommentsPagePayload:
		if p.ProjectID <= 0 || p.Username == "" || p.Offset < 0 || p.PageSize < 0 {
			return errors.New("invalid comments page payload")
		}
	case AssetRepairPayload:
		if p.ProjectID <= 0 || p.AssetKey == "" {
			return errors.New("invalid asset repair payload")
		}
	default:
		return errors.New("unsupported executor payload")
	}
	return nil
}
