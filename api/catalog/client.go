package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/goplus/rescratch/api/repository"
)

// Client uses the same private HTTPS endpoint and credentials as the repository client.
type Client struct{ Repository repository.RepositoryClient }

type ResponseError struct {
	Status int
	Code   string
}

func (e *ResponseError) Error() string   { return fmt.Sprintf("Catalog HTTP %d: %s", e.Status, e.Code) }
func (e *ResponseError) HTTPStatus() int { return e.Status }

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
		return err
	}
	if len(raw) > limit {
		return errors.New("Catalog response exceeds size limit")
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		var message struct {
			Code string `json:"code"`
		}
		_ = json.Unmarshal(raw, &message)
		return &ResponseError{Status: resp.StatusCode, Code: message.Code}
	}
	return json.Unmarshal(raw, result)
}

func (c Client) State(ctx context.Context, project int64) (State, error) {
	var state State
	err := c.call(ctx, http.MethodGet, project, "/sync-state", nil, &state)
	if err == nil && (state.ProjectID != project || state.RepoID == "") {
		err = errors.New("Catalog state does not identify the requested project and repository")
	}
	return state, err
}

// Publish replays the saved request under its original publication ID when a response is lost.
func (c Client) Publish(ctx context.Context, project int64, key string, request json.RawMessage) (Receipt, error) {
	var receipt Receipt
	err := c.call(ctx, http.MethodPut, project, "/publications/"+url.PathEscape(key), request, &receipt)
	return receipt, err
}
