// Package sched provides the Executor-facing Scheduler Pull/Push client.
package sched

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
	"time"
)

const (
	PullPath   = "/internal/v1/scheduler/executor/pull"
	PushPath   = "/internal/v1/scheduler/executor/push"
	MaxItems   = 256
	MaxWaitMS  = 5000
	MaxReports = 256
)

// PullRequest is the body and request identity for one Pull call.
// SessionID, RequestID, and IdempotencyKey are sent as headers and excluded from JSON.
type PullRequest struct {
	SessionID      string `json:"-"`
	RequestID      string `json:"-"`
	IdempotencyKey string `json:"-"`
	MaxItems       int    `json:"max_items"`
	WaitMS         int    `json:"wait_ms"`
}

type PullResponse struct {
	Items           []Item `json:"items"`
	QueueDepth      int    `json:"queue_depth"`
	NextPollAfterMS int    `json:"next_poll_after_ms"`
}

type Item struct {
	ItemID         string          `json:"item_id"`
	ProjectID      int64           `json:"project_id"`
	TaskType       string          `json:"task_type"`
	Payload        json.RawMessage `json:"payload"`
	LeaseID        string          `json:"lease_id"`
	LeaseExpiresAt time.Time       `json:"lease_expires_at"`
}

type PushRequest struct {
	SessionID      string   `json:"-"`
	RequestID      string   `json:"-"`
	IdempotencyKey string   `json:"-"`
	Reports        []Report `json:"reports"`
}

type Report struct {
	ItemID       string      `json:"item_id"`
	LeaseID      string      `json:"lease_id"`
	State        ReportState `json:"state"`
	Result       *Result     `json:"result,omitempty"`
	ErrorCode    string      `json:"error_code,omitempty"`
	ErrorMessage string      `json:"error_message,omitempty"`
	RetryAt      *time.Time  `json:"retry_at,omitempty"`
	ActualUsage  Usage       `json:"actual_usage,omitempty"`
	FinishedAt   *time.Time  `json:"finished_at,omitempty"`
}

type ReportState string

const (
	StateSucceeded       ReportState = "succeeded"
	StateRetryableFailed ReportState = "retryable_failed"
	StatePermanentFailed ReportState = "permanent_failed"
	StateCancelled       ReportState = "cancelled"
)

func (s ReportState) Valid() bool {
	switch s {
	case StateSucceeded, StateRetryableFailed, StatePermanentFailed, StateCancelled:
		return true
	default:
		return false
	}
}

type Result struct {
	Outcome       string   `json:"outcome,omitempty"`
	RepoID        string   `json:"repo_id,omitempty"`
	PublicationID string   `json:"publication_id,omitempty"`
	VersionID     string   `json:"version_id,omitempty"`
	FilesComplete *bool    `json:"files_complete,omitempty"`
	MissingAssets []string `json:"missing_assets,omitempty"`
}

type Usage struct {
	HTTPRequests  int64 `json:"http_requests,omitempty"`
	DownloadBytes int64 `json:"download_bytes,omitempty"`
	UploadBytes   int64 `json:"upload_bytes,omitempty"`
	WorkerMS      int64 `json:"worker_ms,omitempty"`
}

type PushResponse struct {
	Accepted  []ReportAck `json:"accepted"`
	Duplicate []ReportAck `json:"duplicate"`
	Rejected  []ReportAck `json:"rejected"`
}

type ReportAck struct {
	ItemID  string      `json:"item_id"`
	State   ReportState `json:"state,omitempty"`
	Code    string      `json:"code,omitempty"`
	Message string      `json:"message,omitempty"`
}

type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

func NewClient(baseURL, token string, httpClient *http.Client) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(baseURL, "/"))
	if err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))) {
		return nil, errors.New("invalid scheduler URL")
	}
	if strings.TrimSpace(token) == "" || strings.ContainsAny(token, " \t\r\n") || httpClient == nil {
		return nil, errors.New("invalid scheduler token or HTTP client")
	}
	c := *httpClient
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), token: token, http: &c}, nil
}

func (c *Client) Pull(ctx context.Context, in PullRequest) (PullResponse, error) {
	var out PullResponse
	if err := validatePull(in); err != nil {
		return out, err
	}
	err := c.call(ctx, PullPath, in.SessionID, in.RequestID, in.IdempotencyKey, in, &out)
	return out, err
}

func (c *Client) Push(ctx context.Context, in PushRequest) (PushResponse, error) {
	var out PushResponse
	if err := validatePush(in); err != nil {
		return out, err
	}
	err := c.call(ctx, PushPath, in.SessionID, in.RequestID, in.IdempotencyKey, in, &out)
	return out, err
}

func validatePull(in PullRequest) error {
	if strings.TrimSpace(in.SessionID) == "" || strings.TrimSpace(in.RequestID) == "" || strings.TrimSpace(in.IdempotencyKey) == "" {
		return errors.New("scheduler pull requires session_id, request_id and idempotency_key")
	}
	if in.MaxItems < 1 || in.MaxItems > MaxItems {
		return fmt.Errorf("max_items must be between 1 and %d", MaxItems)
	}
	if in.WaitMS < 0 || in.WaitMS > MaxWaitMS {
		return fmt.Errorf("wait_ms must be between 0 and %d", MaxWaitMS)
	}
	return nil
}

func validatePush(in PushRequest) error {
	if strings.TrimSpace(in.SessionID) == "" || strings.TrimSpace(in.RequestID) == "" || strings.TrimSpace(in.IdempotencyKey) == "" {
		return errors.New("scheduler push requires session_id, request_id and idempotency_key")
	}
	if len(in.Reports) < 1 || len(in.Reports) > MaxReports {
		return fmt.Errorf("reports must contain between 1 and %d items", MaxReports)
	}
	for _, report := range in.Reports {
		if strings.TrimSpace(report.ItemID) == "" || strings.TrimSpace(report.LeaseID) == "" || !report.State.Valid() {
			return errors.New("invalid scheduler report")
		}
		for _, n := range []int64{report.ActualUsage.HTTPRequests, report.ActualUsage.DownloadBytes, report.ActualUsage.UploadBytes, report.ActualUsage.WorkerMS} {
			if n < 0 {
				return errors.New("scheduler usage must be non-negative")
			}
		}
	}
	return nil
}

func (c *Client) call(ctx context.Context, path, sessionID, requestID, idempotencyKey string, input, output any) error {
	if c == nil || c.http == nil || c.baseURL == "" || c.token == "" {
		return errors.New("invalid scheduler client")
	}
	body, err := json.Marshal(input)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("X-Executor-Session", sessionID)
	req.Header.Set("Idempotency-Key", idempotencyKey)
	req.Header.Set("X-Request-ID", requestID)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20+1))
	if err != nil {
		return err
	}
	if len(data) > 1<<20 {
		return errors.New("scheduler response too large")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return decodeError(resp.StatusCode, data)
	}
	if output == nil || len(data) == 0 {
		return nil
	}
	if err := json.Unmarshal(data, output); err != nil {
		return fmt.Errorf("invalid scheduler response: %w", err)
	}
	return nil
}

type Error struct {
	Status       int
	Code         string `json:"code"`
	Message      string `json:"message"`
	RequestID    string `json:"requestId"`
	Retryable    bool   `json:"retryable"`
	RetryAfterMS int64  `json:"retryAfterMs"`
}

func (e *Error) Error() string {
	if e == nil {
		return "scheduler request failed"
	}
	if e.Code == "" {
		return fmt.Sprintf("scheduler HTTP %d", e.Status)
	}
	if e.Message == "" {
		return fmt.Sprintf("scheduler HTTP %d (%s)", e.Status, e.Code)
	}
	return fmt.Sprintf("scheduler HTTP %d (%s): %s", e.Status, e.Code, e.Message)
}

func (e *Error) RetryAfter() time.Duration {
	if e == nil || e.RetryAfterMS <= 0 {
		return 0
	}
	return time.Duration(e.RetryAfterMS) * time.Millisecond
}

func decodeError(status int, data []byte) error {
	var out Error
	if json.Unmarshal(data, &out) != nil {
		out.Message = strings.TrimSpace(string(data))
	}
	out.Status = status
	return &out
}
