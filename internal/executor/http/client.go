package executorhttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	api "github.com/goplus/rescratch/api/executor"
	scheduler "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
)

// Client 固定连接部署时授权的执行器，绝不按任务内容或历史地址转发凭据。
type Client struct {
	BaseURL string       // 私有服务地址
	Token   string       // 调度令牌或独立的只读令牌
	HTTP    *http.Client // 包含请求超时和可信证书配置
}

var _ scheduler.RecoveryAdapter = Client{}

var errNotAccepted = errors.New("executor dispatch not found")

func (c Client) Validate() error {
	if _, err := api.ServiceURL(c.BaseURL); err != nil || !validToken(c.Token) || c.HTTP == nil {
		return errors.New("invalid executor client configuration")
	}
	return nil
}

func (c Client) call(ctx context.Context, path string, body, out any) error {
	if err := c.Validate(); err != nil {
		return err
	}
	method := http.MethodGet
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		method, reader = http.MethodPost, bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	client := *c.HTTP
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	const maxResponse = 16 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse+1))
	if err != nil {
		return err
	}
	if len(data) > maxResponse {
		return errors.New("executor response too large")
	}
	if resp.StatusCode != 200 && resp.StatusCode != 202 {
		var rejection api.ErrorResponse
		_ = json.Unmarshal(data, &rejection)
		if resp.StatusCode == 404 && rejection.Code == "DISPATCH_NOT_FOUND" {
			return errNotAccepted
		}
		return fmt.Errorf("executor HTTP %d (%s)", resp.StatusCode, rejection.Code)
	}
	return json.Unmarshal(data, out)
}

func (c Client) Dispatch(ctx context.Context, target scheduler.Target, d scheduler.Dispatch) (scheduler.Disposition, error) {
	if target.Endpoint != c.BaseURL || target.SessionID == "" {
		return scheduler.Unknown, errors.New("unexpected executor target")
	}
	d.SessionID = target.SessionID
	var run executor.Run
	if err := c.call(ctx, api.DispatchPath, d, &run); err != nil {
		return scheduler.Unknown, err
	}
	if run.DispatchID != d.DispatchID || run.TaskID != d.TaskID || run.AttemptID != d.AttemptID || run.SessionID != target.SessionID ||
		run.LeaseID != d.LeaseID || string(run.TaskType) != d.TaskType || !scheduler.AttemptStatus(run.State).Reportable() {
		return scheduler.Unknown, errors.New("executor acknowledgement mismatch")
	}
	return scheduler.Accepted, nil
}

func (c Client) lookup(ctx context.Context, target scheduler.Target, id string) (executor.Run, error) {
	var run executor.Run
	if target.Endpoint != c.BaseURL || target.SessionID == "" || id == "" {
		return run, errors.New("unexpected executor target")
	}
	if err := c.call(ctx, api.DispatchPath+"/"+url.PathEscape(id), nil, &run); err != nil {
		return run, err
	}
	if run.DispatchID != id || run.SessionID != target.SessionID || !scheduler.AttemptStatus(run.State).Reportable() {
		return run, errors.New("executor dispatch mismatch")
	}
	return run, nil
}

func (c Client) Inspect(ctx context.Context, target scheduler.Target, id string) (scheduler.Disposition, error) {
	// 单次查询未找到无法排除在途请求。只有原节点原子封存编号才能释放预留。
	_, err := c.lookup(ctx, target, id)
	if err == nil {
		return scheduler.Accepted, nil
	}
	if !errors.Is(err, errNotAccepted) {
		return scheduler.Unknown, err
	}
	// 查无记录时再次核对地址背后的节点，避免向接管该地址的其他节点封存旧任务。
	h, err := c.Heartbeat(ctx)
	if err != nil {
		return scheduler.Unknown, err
	}
	if target.ExecutorID == "" || h.ExecutorID != target.ExecutorID || h.SessionID == "" {
		return scheduler.Unknown, ErrIdentityMismatch
	}
	req := api.FenceRequest{DispatchID: id, SessionID: target.SessionID}
	var outcome api.FenceResult
	if err = c.call(ctx, api.FencePath, req, &outcome); err != nil {
		return scheduler.Unknown, err
	}
	if outcome.FenceRequest != req || outcome.Disposition != scheduler.Rejected && outcome.Disposition != scheduler.Accepted {
		return scheduler.Unknown, errors.New("executor fence mismatch")
	}
	return outcome.Disposition, nil
}

func (c Client) FinalReport(ctx context.Context, target scheduler.Target, id string) (*scheduler.ExecutionReport, error) {
	run, err := c.lookup(ctx, target, id)
	if err != nil || run.State == executor.RunRunning || run.State == executor.RunAccepted {
		return nil, err
	}
	r := run.Report()
	return &r, nil
}

func (c Client) Heartbeat(ctx context.Context) (scheduler.ExecutorSnapshot, error) {
	var h scheduler.ExecutorSnapshot
	err := c.call(ctx, api.HeartbeatPath, nil, &h)
	return h, err
}

func (c Client) Reports(ctx context.Context) ([]scheduler.ExecutionReport, error) {
	var batch []scheduler.ExecutionReport
	err := c.call(ctx, api.ReportsPath, nil, &batch)
	return batch, err
}

func (c Client) Confirm(ctx context.Context, r scheduler.ExecutionReport) error {
	return c.confirm(ctx, api.Confirmation{DispatchID: r.DispatchID, Sequence: r.Sequence})
}

// Quarantine 将永久拒绝的报告从自动轮询中隔离。
func (c Client) Quarantine(ctx context.Context, r scheduler.ExecutionReport) error {
	return c.confirm(ctx, api.Confirmation{DispatchID: r.DispatchID, Sequence: r.Sequence, Quarantine: true})
}

func (c Client) confirm(ctx context.Context, want api.Confirmation) error {
	var got api.Confirmation
	if err := c.call(ctx, api.ConfirmPath, want, &got); err != nil {
		return err
	}
	if want != got {
		return errors.New("executor confirmation mismatch")
	}
	return nil
}

func (c Client) ReadResult(ctx context.Context, ref api.ResultRef, cursor *api.Cursor, limit int) (api.ResultPage, error) {
	var page api.ResultPage
	if ref == "" || limit < 1 || limit > 1000 {
		return page, errors.New("invalid executor result request")
	}
	q := url.Values{"limit": {strconv.Itoa(limit)}}
	if cursor != nil {
		q.Set("cursor", string(*cursor))
	}
	err := c.call(ctx, api.ResultPath+"/"+url.PathEscape(string(ref))+"?"+q.Encode(), nil, &page)
	if err == nil && (page.TaskID == "" || page.Version != 1 || len(page.Items) > limit || len(page.Results) > limit || len(page.Results) > 0 && (len(page.Items) > 0 || page.Collection != nil) || page.Collection != nil && (len(page.Items) > 0 || page.NextCursor != nil)) {
		return api.ResultPage{}, executor.ErrInvalidResult
	}
	return page, err
}
