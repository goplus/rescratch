package web

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	executorapi "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/web"
)

func WithExecutorReports(reader AdminReader) HandlerOption {
	return func(s *server) { s.admin = reader }
}

type ExecutorReports struct {
	baseURL, token string
	client         *http.Client
}

func NewExecutorReports(endpoint, token, tokenEnv string) (*ExecutorReports, error) {
	u, err := executorapi.ServiceURL(endpoint)
	if err != nil {
		return nil, err
	}
	if _, err := NewTokenAuthorizer(token); err != nil {
		return nil, fmt.Errorf("invalid Executor read token configuration: %s requires 16 to 4096 bytes without spaces, tabs or newlines", tokenEnv)
	}
	return &ExecutorReports{baseURL: strings.TrimRight(u.String(), "/"), token: token,
		client: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (s *ExecutorReports) get(ctx context.Context, path string, q url.Values, result any) error {
	address := s.baseURL + path
	if len(q) > 0 {
		address += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+s.token)
	resp, err := s.client.Do(req)
	if err != nil {
		return ErrStorageUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK {
		return json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(result)
	}
	if resp.StatusCode == http.StatusBadRequest || (resp.StatusCode == http.StatusNotFound && strings.HasPrefix(path, executorapi.HistoryRunsPath+"/")) {
		var body executorapi.ErrorResponse
		if json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&body) == nil {
			switch {
			case resp.StatusCode == http.StatusBadRequest && body.Code == "INVALID_ARGUMENT":
				return errInvalidReportQuery
			case resp.StatusCode == http.StatusBadRequest && body.Code == "INVALID_MARKER":
				return errInvalidReportMarker
			case resp.StatusCode == http.StatusNotFound && body.Code == "COLLECTION_RUN_NOT_FOUND":
				return ErrCollectionRunNotFound
			}
		}
	}
	return ErrStorageUnavailable
}

func (s *ExecutorReports) ListCollectionRuns(ctx context.Context, q url.Values) (r api.ListCollectionRunsResponse, err error) {
	err = s.get(ctx, executorapi.HistoryRunsPath, q, &r)
	return
}
func (s *ExecutorReports) GetCollectionRun(ctx context.Context, id string) (r api.CollectionRunSummaryResponse, err error) {
	err = s.get(ctx, executorapi.HistoryRunsPath+"/"+id, nil, &r)
	return
}
func (s *ExecutorReports) ListCollectionRunResults(ctx context.Context, id string, q url.Values) (r api.ListCollectionRunResultsResponse, err error) {
	err = s.get(ctx, executorapi.HistoryRunsPath+"/"+id+"/results", q, &r)
	return
}
func (s *ExecutorReports) GetRunRequestStats(ctx context.Context, id string) (r api.GetRunRequestStatsResponse, err error) {
	err = s.get(ctx, executorapi.HistoryRunsPath+"/"+id+"/request-stats", nil, &r)
	return
}

func (s *ExecutorReports) ListCollectionResults(ctx context.Context, q url.Values) (r api.ListCollectionResultsResponse, err error) {
	err = s.get(ctx, executorapi.HistoryCollectionResultsPath, q, &r)
	return
}
