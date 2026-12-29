package archive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
)

// Client uses the same private endpoint and credentials as the repository client.
type Client struct{ Repository RepositoryClient }

type ResponseError struct {
	Status int
	Code   string
}

func (e *ResponseError) Error() string   { return fmt.Sprintf("Catalog HTTP %d: %s", e.Status, e.Code) }
func (e *ResponseError) HTTPStatus() int { return e.Status }

func (e *ResponseError) classified() error {
	code := e.Code
	var kind Kind
	switch {
	case e.Status == http.StatusUnauthorized:
		kind = Authentication
		if code == "" {
			code = "UNAUTHENTICATED"
		}
	case e.Status == http.StatusForbidden:
		kind = Permission
		if code == "" {
			code = "PERMISSION_DENIED"
		}
	case e.Status == http.StatusBadRequest || e.Status == http.StatusNotFound || e.Status == http.StatusConflict:
		kind = Conflict
	case e.Status == http.StatusTooManyRequests || e.Status >= 500:
		kind = Transient
	default:
		// An unrecognized response does not establish whether publication succeeded.
		return e
	}
	return &Error{Kind: kind, Code: code, Cause: e,
		RepairObjects: e.Status == http.StatusConflict && code == "OBJECT_REQUIRED"}
}

func (c Client) call(ctx context.Context, method string, project int64, path string, body []byte, result any) error {
	endpoint := "/internal/v1/catalog/projects/" + strconv.FormatInt(project, 10) + path
	return c.callEndpoint(ctx, method, endpoint, body, result)
}

const CurrentVersionsPath = "/internal/v1/catalog/current-versions/batch-read"

// CurrentVersions 只返回当前版本的源码凭证和缺件，不传输完整文件树。
func (c Client) CurrentVersions(ctx context.Context, ids []int64) ([]State, error) {
	if len(ids) == 0 || len(ids) > 64 {
		return nil, errors.New("invalid version batch")
	}
	raw, err := json.Marshal(ids)
	if err != nil {
		return nil, err
	}
	var states []State
	if err = c.callEndpoint(ctx, http.MethodPost, CurrentVersionsPath, raw, &states); err != nil {
		return nil, err
	}
	if len(states) != len(ids) {
		return nil, ErrUnavailable
	}
	for i, s := range states {
		if s.ProjectID != ids[i] || s.RepoID == "" {
			return nil, ErrUnavailable
		}
	}
	return states, nil
}
func (c Client) callEndpoint(ctx context.Context, method, endpoint string, body []byte, result any) error {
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
		return &Error{Kind: Transient, Cause: err}
	}
	if len(raw) > limit {
		return &Error{Kind: Transient, Code: "INVALID_RESPONSE", Cause: errors.New("Catalog response exceeds size limit")}
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		var message struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(raw, &message)
		return (&ResponseError{Status: resp.StatusCode, Code: message.Code}).classified()
	}
	if err := json.Unmarshal(raw, result); err != nil {
		return &Error{Kind: Transient, Code: "INVALID_RESPONSE", Cause: err}
	}
	return nil
}

// RepoID reads only the project mapping, including from older full-state responses.
func (c Client) RepoID(ctx context.Context, project int64) (string, error) {
	var repo ProjectRepo
	if err := c.call(ctx, http.MethodGet, project, "/sync-state?view=repo", nil, &repo); err != nil {
		return "", err
	}
	if repo.ProjectID != project || repo.RepoID == "" {
		return "", &Error{Kind: Transient, Code: "INVALID_RESPONSE", Cause: errors.New("invalid project repository mapping")}
	}
	return repo.RepoID, nil
}

func (c Client) State(ctx context.Context, project int64) (State, error) {
	var state State
	err := c.call(ctx, http.MethodGet, project, "/sync-state", nil, &state)
	if err == nil && (state.ProjectID != project || state.RepoID == "") {
		err = &Error{Kind: Transient, Code: "INVALID_RESPONSE", Cause: errors.New("Catalog state does not identify the requested project and repository")}
	}
	return state, err
}

// Publish replays the saved request under its original publication ID when a response is lost.
func (c Client) Publish(ctx context.Context, project int64, key string, request json.RawMessage) (Receipt, error) {
	var receipt Receipt
	err := c.call(ctx, http.MethodPut, project, "/publications/"+url.PathEscape(key), request, &receipt)
	return receipt, err
}

// Receipt 读取原发布的冻结凭证，不重新发布。只读身份也可核对采集侧保存的观察。
func (c Client) Receipt(ctx context.Context, project int64, key string) (Receipt, error) {
	var r Receipt
	if !repositoryID.MatchString(key) || len(key) > 128 {
		return r, errors.New("invalid publication ID")
	}
	err := c.call(ctx, http.MethodGet, project, "/publications/"+key, nil, &r)
	if err == nil && (r.ProjectID != project || r.PublicationID != key) {
		return Receipt{}, &Error{Kind: Transient, Code: "INVALID_RESPONSE", Cause: errors.New("unexpected publication identity")}
	}
	return r, err
}
