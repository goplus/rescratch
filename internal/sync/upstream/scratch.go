package upstream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
)

type RequestGate interface {
	Wait(context.Context) error
	Observe(RequestAttempt, time.Duration) *ControlEvent
}

type Scratch struct {
	UserAgent                                                  string
	Client                                                     *http.Client
	Gate                                                       RequestGate
	Audit                                                      func(context.Context, RequestAttempt) error
	RecordThrottle                                             func(context.Context, uuid.UUID, ControlEvent) error
	Attempts                                                   int32
	Backoff                                                    time.Duration
	MaxBytes                                                   int64
	MetadataURL, ProjectURL, AssetURL, BackupURL, ThumbnailURL string
	ProjectHost                                                string
	ObservePause                                               func(time.Time)
}

const maxRetryAfter = 24 * time.Hour

type CheckedScratchMetadata struct {
	ProjectID  int64
	ObservedAt time.Time
	Modified   *time.Time
	Snapshot   json.RawMessage
	Token      string `json:"-"`
}

type MetadataSnapshot struct {
	archiveapi.Metadata
	Stats archiveapi.Metrics `json:"stats"`
}

type RequestKey struct {
	Run     uuid.UUID
	Project int64
}

type Response struct {
	Status int
	Body   []byte
	Code   string
}

// upstreamFailure 表示上游临时故障（连接断开、超时、5xx），只影响当前作品并按任务重试。
type Failure struct {
	Code string
}

func (e *Failure) Error() string {
	return "scratch upstream transient failure: " + e.Code
}

// transientFailure 取出上游临时故障；明确的客户端结论返回 nil，仍按原规则结算。
func (out Response) TransientFailure() *Failure {
	switch {
	case out.Code == "UPSTREAM_NETWORK_ERROR", strings.HasPrefix(out.Code, "UPSTREAM_HTTP_5"):
		return &Failure{Code: out.Code}
	}
	return nil
}

func (s Scratch) Get(ctx context.Context, key RequestKey, endpoint archiveapi.EndpointKind, target, address string, check func([]byte) string) (Response, error) {
	if s.Client == nil || s.Gate == nil || s.Audit == nil || s.Attempts <= 0 || s.MaxBytes <= 0 {
		return Response{}, errors.New("invalid Scratch request configuration")
	}
	client := *s.Client
	// 禁止自动重定向，每一次实际尝试都必须经过限速和审计。
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	for retry := int32(0); retry < s.Attempts; retry++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
		if err != nil {
			return Response{}, errors.New("invalid Scratch endpoint")
		}
		if s.UserAgent != "" {
			req.Header.Set("User-Agent", s.UserAgent)
		}
		_, endGate := measure(ctx, "waitGate")
		err = s.Gate.Wait(ctx)
		endGate()
		if err != nil {
			return Response{}, err
		}
		start := time.Now()
		var firstByte atomic.Pointer[int64]
		req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{GotFirstResponseByte: func() {
			ms := time.Since(start).Milliseconds()
			firstByte.Store(&ms)
		}}))
		resp, requestErr := client.Do(req)
		out := Response{Code: "UPSTREAM_NETWORK_ERROR"}
		a := RequestAttempt{RunID: key.Run, ProjectID: key.Project, EndpointKind: endpoint,
			TargetIdentifier: target, RequestedAt: start.UTC(), RetryNumber: retry}
		var delay time.Duration
		if requestErr == nil {
			out.Status = resp.StatusCode
			Status := int16(out.Status)
			a.HTTPStatus = &Status
			out.Body, err = io.ReadAll(io.LimitReader(resp.Body, s.MaxBytes+1))
			resp.Body.Close()
			size := int64(len(out.Body))
			a.ResponseBytes = &size
			if out.Status == http.StatusTooManyRequests || out.Status == http.StatusServiceUnavailable {
				delay = RetryAfter(resp.Header.Get("Retry-After"), time.Now())
			}
			switch {
			case err != nil:
				out.Code = "UPSTREAM_NETWORK_ERROR"
			case size > s.MaxBytes:
				out.Code = "UPSTREAM_RESPONSE_TOO_LARGE"
			case out.Status != http.StatusOK:
				out.Code = fmt.Sprintf("UPSTREAM_HTTP_%d", out.Status)
			default:
				out.Code = ""
				if check != nil {
					out.Code = check(out.Body)
				}
			}
		}
		a.FirstByteMS = firstByte.Load()
		a.DurationMS = time.Since(start).Milliseconds()
		a.Succeeded = out.Code == ""
		if !a.Succeeded {
			a.ErrorCode = &out.Code
		}
		event := s.Gate.Observe(a, delay)
		var pause *RetryAfterError
		if delay > MaxInlineRetryAfter {
			pause = &RetryAfterError{ResumeAt: time.Now().Add(delay)}
			if s.ObservePause != nil {
				s.ObservePause(pause.ResumeAt)
			}
		}
		auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		err = s.Audit(auditCtx, a)
		if err == nil && event != nil && s.RecordThrottle != nil {
			err = s.RecordThrottle(auditCtx, key.Run, *event)
		}
		cancel()
		if err != nil {
			return Response{}, fmt.Errorf("record Scratch request audit: %w", err)
		}
		if err = ctx.Err(); err != nil {
			return Response{}, err
		}
		if pause != nil {
			return Response{}, pause
		}
		if a.Succeeded || retry+1 == s.Attempts || out.Status == http.StatusForbidden ||
			(out.Status == http.StatusNotFound && endpoint == archiveapi.EndpointMetadata) {
			return out, nil
		}
		_, endRetry := measure(ctx, "waitRetry")
		timer := time.NewTimer(s.Backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			endRetry()
			return Response{}, ctx.Err()
		case <-timer.C:
			endRetry()
		}
	}
	panic("Scratch retry budget was validated")
}

func RetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil && seconds <= uint64(maxRetryAfter/time.Second) {
		return time.Duration(seconds) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		if delay := at.Sub(now); delay > 0 && delay <= maxRetryAfter {
			return delay
		}
	}
	return 0
}

func (s Scratch) Metadata(ctx context.Context, key RequestKey) (*CheckedScratchMetadata, archiveapi.CollectionResultStatus, error) {
	var Metadata *CheckedScratchMetadata
	var public bool
	id := strconv.FormatInt(key.Project, 10)
	out, err := s.Get(ctx, key, archiveapi.EndpointMetadata, "project:"+id, strings.TrimRight(s.MetadataURL, "/")+"/"+id, func(data []byte) string {
		var wire struct {
			MetadataSnapshot
			Token string `json:"project_token"`
		}
		if json.Unmarshal(data, &wire) != nil || wire.ID != key.Project || wire.Public == nil {
			return "INVALID_METADATA"
		}
		public = *wire.Public
		// 只保存采集需要的字段。令牌、头像和未识别字段不会进入发布数据。
		Snapshot, err := json.Marshal(wire.MetadataSnapshot)
		if err != nil {
			return "INVALID_METADATA"
		}
		Metadata = &CheckedScratchMetadata{wire.ID, time.Now().UTC(), wire.History.Modified, Snapshot, wire.Token}
		return ""
	})
	if err != nil {
		return nil, "", err
	}
	if out.Status == http.StatusNotFound || (out.Code == "" && !public) {
		return nil, archiveapi.CollectionResultInaccessible, nil
	}
	if out.Code != "" {
		if transient := out.TransientFailure(); transient != nil {
			return nil, "", transient
		}
		return nil, archiveapi.CollectionResultFailed, nil
	}
	return Metadata, "", nil
}

func (s Scratch) Project(ctx context.Context, key RequestKey, metadata *CheckedScratchMetadata) (Response, error) {
	base, err := url.Parse(s.ProjectURL)
	host := s.ProjectHost
	if host == "" {
		host = "projects.scratch.mit.edu"
	}
	if err != nil || base.Scheme != "https" || !strings.EqualFold(base.Hostname(), host) ||
		base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" {
		return Response{}, errors.New("invalid Scratch project endpoint: expected HTTPS on the trusted project host")
	}
	id := strconv.FormatInt(key.Project, 10)
	endpoint := base.JoinPath(id)
	endpoint.RawQuery = url.Values{"token": {metadata.Token}}.Encode()
	return s.Get(ctx, key, archiveapi.EndpointProjectFile, "project:"+id, endpoint.String(), func(data []byte) string {
		if len(data) == 0 {
			return "EMPTY_PROJECT_FILE"
		}
		return ""
	})
}

// ControlEvent 定义 control_events JSONB 内部格式，沿用设计文档的 snake_case 键。
type ControlEvent struct {
	At          time.Time                `json:"at"`                  // 动作发生时间。
	Action      archiveapi.ControlAction `json:"action"`              // 控制动作。
	Reason      string                   `json:"reason"`              // 触发原因。
	PreviousRPS float64                  `json:"previous_rps"`        // 调整前请求速率。
	NewRPS      float64                  `json:"new_rps"`             // 调整后请求速率，暂停时为 0。
	ResumeAt    *time.Time               `json:"resume_at,omitempty"` // 上游允许恢复请求的时间，仅暂停事件填写。
}

// RequestAttempt 对应 request_attempts，每个实际上游 HTTP 请求新增一条。
// 不得在 TargetIdentifier、ErrorCode 等字段保存 token 或带 token 的 URL。
type RequestAttempt struct {
	RequestID        int64                   // 内部请求流水号，主键。
	RunID            uuid.UUID               // 所属运行。
	ProjectID        int64                   // 目标项目 ID，不要求已在 projects 中存在。
	EndpointKind     archiveapi.EndpointKind // 上游接口分类。
	TargetIdentifier string                  // 脱敏目标，例如 project:1444034134。
	RequestedAt      time.Time               // 请求发起时间。
	FirstByteMS      *int64                  // 首字节耗时（毫秒），未知时为空。
	DurationMS       int64                   // 请求总耗时（毫秒）。
	HTTPStatus       *int16                  // HTTP 状态码，网络错误时可为空。
	ResponseBytes    *int64                  // 响应字节数，未知时为空。
	RetryNumber      int32                   // HTTP 重试序号，首次请求为 0。
	ErrorCode        *string                 // 超时、限流等原因码。
	CacheStatus      *string                 // 可观测到的 CDN 缓存状态。
	Succeeded        bool                    // 本次请求是否成功。
}

const MaxInlineRetryAfter = 10 * time.Minute

type RetryAfterError struct {
	ResumeAt time.Time
}

func (e *RetryAfterError) Error() string {
	return fmt.Sprintf("Scratch requested a pause until %s", e.ResumeAt.UTC().Format(time.RFC3339))
}

type measureKey struct{}

func WithMeasure(ctx context.Context, measure func(context.Context, string) (context.Context, func())) context.Context {
	return context.WithValue(ctx, measureKey{}, measure)
}
func measure(ctx context.Context, stage string) (context.Context, func()) {
	if f, ok := ctx.Value(measureKey{}).(func(context.Context, string) (context.Context, func())); ok {
		return f(ctx, stage)
	}
	return ctx, func() {}
}
