package web

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	syncapi "github.com/goplus/rescratch/api/sync"
	api "github.com/goplus/rescratch/api/web"
)

func WithSyncReports(reader AdminReader) HandlerOption {
	return func(s *server) { s.admin = reader }
}

type SyncReports struct {
	baseURL, token string
	client         *http.Client
}

func NewSyncReports(endpoint, token string) (*SyncReports, error) {
	u, err := syncapi.ServiceURL(endpoint)
	if err != nil {
		return nil, err
	}
	if _, err := NewTokenAuthorizer(token); err != nil {
		return nil, errors.New("invalid Sync read token configuration: RESCRATCH_SYNC_READ_TOKEN requires 16 to 4096 bytes without spaces, tabs or newlines")
	}
	return &SyncReports{baseURL: strings.TrimRight(u.String(), "/"), token: token,
		client: &http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (s *SyncReports) get(ctx context.Context, path string, q url.Values, result any) error {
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
	if resp.StatusCode == http.StatusBadRequest || (resp.StatusCode == http.StatusNotFound && strings.HasPrefix(path, syncapi.RunsPath+"/")) {
		var body syncapi.ErrorResponse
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

func (s *SyncReports) ListCollectionRuns(ctx context.Context, q url.Values) (r api.ListCollectionRunsResponse, err error) {
	err = s.get(ctx, syncapi.RunsPath, q, &r)
	return
}
func (s *SyncReports) GetCollectionRun(ctx context.Context, id string) (r api.CollectionRunSummaryResponse, err error) {
	err = s.get(ctx, syncapi.RunsPath+"/"+id, nil, &r)
	return
}
func (s *SyncReports) ListCollectionRunResults(ctx context.Context, id string, q url.Values) (r api.ListCollectionRunResultsResponse, err error) {
	err = s.get(ctx, syncapi.RunsPath+"/"+id+"/results", q, &r)
	return
}
func (s *SyncReports) GetRunRequestStats(ctx context.Context, id string) (r api.GetRunRequestStatsResponse, err error) {
	err = s.get(ctx, syncapi.RunsPath+"/"+id+"/request-stats", nil, &r)
	return
}

func (s *SyncReports) ListCollectionResults(ctx context.Context, q url.Values) (r api.ListCollectionResultsResponse, err error) {
	err = s.get(ctx, syncapi.CollectionResultsPath, q, &r)
	return
}

func (s *SyncReports) ListScheduleSubmissions(ctx context.Context, q url.Values) (r syncapi.SubmissionsPage, err error) {
	err = s.get(ctx, syncapi.ScheduleSubmissionsPath, q, &r)
	return
}
