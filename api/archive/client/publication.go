package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archiveerr"
)

// Client uses the same private HTTPS endpoint and credentials as the repository client.
type Client struct{ Repository RepositoryClient }

type ResponseError struct {
	Status int
	Code   string
}

func (e *ResponseError) Error() string   { return fmt.Sprintf("Catalog HTTP %d: %s", e.Status, e.Code) }
func (e *ResponseError) HTTPStatus() int { return e.Status }

func (e *ResponseError) classified() error {
	code := e.Code
	var kind archiveerr.Kind
	switch {
	case e.Status == http.StatusUnauthorized:
		kind = archiveerr.Authentication
		if code == "" {
			code = "UNAUTHENTICATED"
		}
	case e.Status == http.StatusForbidden:
		kind = archiveerr.Permission
		if code == "" {
			code = "PERMISSION_DENIED"
		}
	case e.Status == http.StatusBadRequest || e.Status == http.StatusNotFound || e.Status == http.StatusConflict:
		kind = archiveerr.Conflict
	case e.Status == http.StatusTooManyRequests || e.Status >= 500:
		kind = archiveerr.Transient
	default:
		// An unrecognized response does not establish whether publication succeeded.
		return e
	}
	return &archiveerr.Error{Kind: kind, Code: code, Cause: e,
		RepairObjects: e.Status == http.StatusConflict && code == "OBJECT_REQUIRED"}
}

func (c Client) call(ctx context.Context, method string, project int64, path string, body []byte, result any) error {
	endpoint := "/internal/v1/catalog/projects/" + strconv.FormatInt(project, 10) + path
	resp, err := c.Repository.ServiceRequest(ctx, method, endpoint, "application/json", "", body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	// A sync-state response includes the full file inventory.
	const limit = 16 << 20
	raw, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &archiveerr.Error{Kind: archiveerr.Transient, Cause: err}
	}
	if len(raw) > limit {
		return &archiveerr.Error{Kind: archiveerr.Transient, Code: "INVALID_RESPONSE", Cause: errors.New("Catalog response exceeds size limit")}
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		var message struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(raw, &message)
		return (&ResponseError{Status: resp.StatusCode, Code: message.Code}).classified()
	}
	if err := json.Unmarshal(raw, result); err != nil {
		return &archiveerr.Error{Kind: archiveerr.Transient, Code: "INVALID_RESPONSE", Cause: err}
	}
	return nil
}

func (c Client) State(ctx context.Context, project int64) (archiveapi.State, error) {
	var state archiveapi.State
	err := c.call(ctx, http.MethodGet, project, "/sync-state", nil, &state)
	if err == nil && (state.ProjectID != project || state.RepoID == "") {
		err = &archiveerr.Error{Kind: archiveerr.Transient, Code: "INVALID_RESPONSE", Cause: errors.New("Catalog state does not identify the requested project and repository")}
	}
	return state, err
}

// Publish replays the saved request under its original publication ID when a response is lost.
func (c Client) Publish(ctx context.Context, project int64, key string, request json.RawMessage) (archiveapi.Receipt, error) {
	var receipt archiveapi.Receipt
	err := c.call(ctx, http.MethodPut, project, "/publications/"+url.PathEscape(key), request, &receipt)
	return receipt, err
}
