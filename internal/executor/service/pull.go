package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
	executorhttp "github.com/goplus/rescratch/internal/executor/http"
	"golang.org/x/sync/errgroup"
)

type pullClient struct {
	base, token, session string
	client               *http.Client
}

func newPullClient(base, token string) *pullClient {
	return &pullClient{base: strings.TrimRight(base, "/"), token: token, session: "pull-" + uuid.NewString(),
		client: &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
}

func (c *pullClient) post(ctx context.Context, path, session, key string, in, out any) error {
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("X-Executor-Session", session)
	req.Header.Set("Idempotency-Key", key)
	res, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("Core HTTP %d", res.StatusCode)
	}
	return json.NewDecoder(res.Body).Decode(out)
}

func pause(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// 长轮询期间恢复任务可能占用空位，受理时仍以本机执行池为准。
func (c *pullClient) pull(ctx context.Context, h *executorhttp.Handler, slots int) error {
	for ctx.Err() == nil {
		free := slots - h.Active()
		if free <= 0 {
			pause(ctx, 50*time.Millisecond)
			continue
		}
		request := api.PullRequest{MaxItems: min(256, free), WaitMS: 3000}
		key := uuid.NewString()
		until := time.Now().Add(9 * time.Minute)
		for delay := time.Second; ctx.Err() == nil && time.Now().Before(until); delay = min(delay*2, 8*time.Second) {
			var response api.PullResponse
			if err := c.post(ctx, api.ExecutorPullPath, c.session, key, request, &response); err != nil {
				if ctx.Err() == nil {
					slog.Warn("领取失败，将沿用请求编号重试", "error", err)
				}
				pause(ctx, delay)
				continue
			}
			// 旧版 Core 不返回尝试身份，停止继续取单，避免耗尽整条队列的租约。
			for _, item := range response.Items {
				if item.AttemptID == "" || item.DispatchID == "" {
					return errors.New("Core 缺少派发或尝试编号，请更新 Core 后重启 Executor")
				}
			}
			if len(response.Items) == 0 {
				pause(ctx, time.Duration(max(100, response.NextPollAfterMS))*time.Millisecond)
			}
			for _, item := range response.Items {
				if ctx.Err() != nil {
					return nil
				}
				d := api.Dispatch{SessionID: c.session, DispatchID: item.DispatchID, AttemptID: item.AttemptID, TaskID: item.ItemID, TaskType: item.TaskType,
					Payload: item.Payload, Deadline: item.Deadline, LeaseID: item.LeaseID, LeaseExpiresAt: &item.LeaseExpiresAt, Checkpoint: item.Checkpoint, CheckpointVersion: item.CheckpointVersion}
				for {
					err := h.AcceptPulled(ctx, d)
					if errors.Is(err, executor.ErrBusy) && pause(ctx, 50*time.Millisecond) {
						continue
					}
					if err != nil && ctx.Err() == nil {
						slog.Error("受理失败，等待 Core 回收租约", "task_id", item.ItemID, "error", err)
					}
					break
				}
			}
			break
		}
	}
	return nil
}

// 报告与领取相互独立，使用冻结记录的原会话和租约，避免进程重启后丢失结算。
func (c *pullClient) push(ctx context.Context, store *executor.PostgresStore) {
	for ctx.Err() == nil {
		reports, err := store.PendingPullReports(ctx)
		if err != nil {
			if ctx.Err() == nil {
				slog.Error("读取待发报告失败", "error", err)
			}
			pause(ctx, time.Second)
			continue
		}
		var group errgroup.Group
		group.SetLimit(8)
		for _, r := range reports {
			if ctx.Err() != nil {
				break
			}
			group.Go(func() error {
				if err := c.send(ctx, store, r); err != nil && ctx.Err() == nil {
					slog.Warn("回报失败，将按退避重试", "dispatch_id", r.DispatchID, "error", err)
				}
				return nil
			})
		}
		group.Wait()
		if len(reports) < 128 {
			pause(ctx, 200*time.Millisecond)
		}
	}
}

func (c *pullClient) send(ctx context.Context, store *executor.PostgresStore, r api.ExecutionReport) error {
	state := api.PushState(r.State)
	if r.State == api.AttemptFailed {
		state = api.PushPermanentFailed
		if r.RetryAt != nil {
			state = api.PushRetryableFailed
		}
	}
	report := api.PushReport{ItemID: r.TaskID, LeaseID: r.LeaseID, State: state, ActualUsage: r.ActualUsage, DurationMS: r.DurationMS,
		Result: r.Result, ResultRef: r.ResultRef, ErrorCode: r.ErrorCode, ErrorMessage: r.ErrorMessage, RetryAt: r.RetryAt}
	var out api.PushResponse
	key := fmt.Sprintf("%s-%d", r.DispatchID, r.Sequence)
	if err := c.post(ctx, api.ExecutorPushPath, r.SessionID, key, api.PushRequest{Reports: []api.PushReport{report}}, &out); err != nil {
		return err
	}
	if len(out.Accepted)+len(out.Duplicate)+len(out.Rejected) == 1 {
		for _, items := range [][]api.PushItemResult{out.Accepted, out.Duplicate} {
			if len(items) == 1 && items[0].ItemID == r.TaskID && items[0].State == state {
				return store.ConfirmReport(ctx, r.DispatchID, r.Sequence)
			}
		}
		if len(out.Rejected) == 1 && out.Rejected[0].ItemID == r.TaskID {
			switch code := out.Rejected[0].Code; code {
			case "LEASE_EXPIRED", "LEASE_MISMATCH", "REPORT_CONFLICT", "ITEM_NOT_FOUND":
				slog.Error("终态被拒绝，隔离报告", "dispatch_id", r.DispatchID, "code", code)
				return store.QuarantineReport(ctx, r.DispatchID, r.Sequence)
			}
		}
	}
	return errors.New("未收到匹配的终态确认")
}
