package schedulerclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	api "github.com/goplus/rescratch/api/scheduler"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
)

// Client 绑定一个站点的提交权限。传输失败时保留原单，只有明确的业务拒绝才结束提交。
type Client struct {
	base  string
	token string
	http  *http.Client
}

func NewClient(base, token string, client *http.Client) (*Client, error) {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))) {
		return nil, errors.New("invalid scheduler URL")
	}
	if !api.ValidSiteToken(token) || client == nil {
		return nil, errors.New("invalid scheduler site token or HTTP client")
	}
	c := *client
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{base, token, &c}, nil
}

func (c *Client) call(ctx context.Context, path string, input, out any) error {
	method := http.MethodGet
	var body io.Reader
	if input != nil {
		b, err := json.Marshal(input)
		if err != nil {
			return err
		}
		method, body = http.MethodPost, bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	const maxBody = 16 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return err
	}
	if len(data) > maxBody {
		return errors.New("scheduler response too large")
	}
	if resp.StatusCode == http.StatusOK {
		return json.Unmarshal(data, out)
	}
	if path == api.TasksPath || strings.HasPrefix(path, api.TasksPath+"/") {
		var full api.QueueFullError
		if resp.StatusCode == http.StatusTooManyRequests && json.Unmarshal(data, &full) == nil && (full.Code == "QUEUE_FULL" || full.Code == "IN_FLIGHT") && full.Retryable && !full.RetryAt.IsZero() && full.Group != "" {
			return &full
		}
		var reject struct {
			Code string `json:"code"`
		}
		if resp.StatusCode == http.StatusUnprocessableEntity && json.Unmarshal(data, &reject) == nil {
			switch reject.Code {
			case "INVALID_TASK", "INPUT_CONFLICT", "UNKNOWN_GROUP", "PERMISSION_DENIED", "ALREADY_ACKED", "REPLAY_EXPIRED":
				return &api.PermanentRejectError{Code: reject.Code}
			}
		}
	}
	if path == api.EventsPath && resp.StatusCode == http.StatusGone {
		return api.ErrCursorExpired
	}
	return fmt.Errorf("scheduler HTTP %d", resp.StatusCode)
}

func (c *Client) SubmitTask(ctx context.Context, s api.TaskSpec) (v api.TaskRef, err error) {
	err = c.call(ctx, api.TasksPath, s, &v)
	if err == nil && (v.TaskID == "" || v.WorkKey != s.WorkKey) {
		err = errors.New("scheduler acknowledgement mismatch")
	}
	return
}
func (c *Client) GetTask(ctx context.Context, id string) (v api.TaskSnapshot, err error) {
	err = c.call(ctx, api.TasksPath+"/"+url.PathEscape(id), nil, &v)
	if err == nil && (v.TaskID != id || v.Status == "") {
		err = errors.New("scheduler task mismatch")
	}
	return
}
func (c *Client) WatchEvents(ctx context.Context, q api.EventCursor) (v api.EventPage, err error) {
	err = c.call(ctx, api.EventsPath, q, &v)
	if err == nil && (v.Events == nil || len(v.Events) > 0 && v.NextCursor == "" || len(v.Events) == 0 && v.NextCursor != q.Cursor) {
		err = errors.New("invalid scheduler event page")
	}
	return
}
func (c *Client) GetUsageDefaults(ctx context.Context, kind string) (v api.UsageDefaults, err error) {
	err = c.call(ctx, api.DefaultsPath+"/"+url.PathEscape(kind), nil, &v)
	if err == nil && (v.Version == "" || v.BaseObjects != 1 || v.Usage == nil) {
		err = errors.New("invalid scheduler usage defaults")
	}
	return
}

func (c *Client) BatchSubmit(ctx context.Context, request api.BatchSubmitRequest) (v api.BatchSubmitResponse, err error) {
	if err = request.Validate(); err != nil {
		return v, err
	}
	err = c.call(ctx, api.BatchSubmitPath, request, &v)
	if err == nil && len(v.Items) != len(request.Items) {
		err = errors.New("scheduler batch acknowledgement mismatch")
	}
	return
}

func (c *Client) PullResults(ctx context.Context, request api.ResultsPullRequest) (v api.ResultsPullResponse, err error) {
	if request.Limit == 0 {
		request.Limit = 100
	}
	if err = request.Validate(); err != nil {
		return v, err
	}
	err = c.call(ctx, api.ResultsPullPath, request, &v)
	return
}

func (c *Client) AckResults(ctx context.Context, request api.ResultsAckRequest) (v api.ResultsAckResponse, err error) {
	if err = request.Validate(); err != nil {
		return v, err
	}
	err = c.call(ctx, api.ResultsAckPath, request, &v)
	if err == nil && len(v.Items) != len(request.TaskIDs) {
		err = errors.New("scheduler acknowledgement mismatch")
	}
	return
}
