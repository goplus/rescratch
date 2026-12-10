package syncapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"
)

// ServiceURL accepts HTTPS endpoints and local HTTP behind the deployment TLS proxy.
func ServiceURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("invalid private service URL")
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && (strings.EqualFold(u.Hostname(), "localhost") || net.ParseIP(u.Hostname()).IsLoopback())) {
		return nil, errors.New("a private service requires HTTPS or loopback HTTP")
	}
	return u, nil
}

func Submit(ctx context.Context, client *http.Client, baseURL, token string, request SubmitRequest) (Run, error) {
	var run Run
	if err := post(ctx, client, baseURL, token, RunsPath, request, &run); err != nil {
		return Run{}, err
	}
	if run.RunID == uuid.Nil {
		return Run{}, errors.New("Sync acknowledgement is missing a valid runId")
	}
	return run, nil
}

// GetRun 读取 Sync 轮次详情，供调度端判断批次状态和逐项结果计数。
func GetRun(ctx context.Context, client *http.Client, baseURL, token string, id uuid.UUID) (CollectionRunSummaryResponse, error) {
	var run CollectionRunSummaryResponse
	if err := get(ctx, client, baseURL, token, RunPath(id), &run); err != nil {
		return CollectionRunSummaryResponse{}, err
	}
	if run.RunID != id.String() {
		return CollectionRunSummaryResponse{}, errors.New("Sync response contains a different runId")
	}
	return run, nil
}

type HTTPError struct {
	Status    int
	Code      string
	RequestID string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("Sync returned HTTP %d (%s, request %s)", e.Status, e.Code, e.RequestID)
}

func post(ctx context.Context, client *http.Client, baseURL, token, path string, request, result any) error {
	if _, err := ServiceURL(baseURL); err != nil {
		return err
	}
	if client == nil || token == "" {
		return errors.New("missing scheduler client or token")
	}
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(baseURL, "/")+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	private := *client
	private.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := private.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	dec := json.NewDecoder(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != 200 && resp.StatusCode != 202 {
		var failure ErrorResponse
		_ = dec.Decode(&failure)
		return &HTTPError{Status: resp.StatusCode, Code: failure.Code, RequestID: failure.RequestID}
	}
	if err := dec.Decode(result); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return errors.New("invalid Sync acknowledgement body")
	}
	return nil
}

func get(ctx context.Context, client *http.Client, baseURL, token, path string, result any) error {
	if _, err := ServiceURL(baseURL); err != nil {
		return err
	}
	if client == nil || token == "" {
		return errors.New("missing scheduler client or token")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	private := *client
	private.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := private.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	dec := json.NewDecoder(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		var failure ErrorResponse
		_ = dec.Decode(&failure)
		return &HTTPError{Status: resp.StatusCode, Code: failure.Code, RequestID: failure.RequestID}
	}
	if err := dec.Decode(result); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return errors.New("invalid Sync response body")
	}
	return nil
}
