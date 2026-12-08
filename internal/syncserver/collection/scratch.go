package collection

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
	"github.com/goplus/rescratch/api/catalog"
	runmodel "github.com/goplus/rescratch/internal/syncserver/run"
)

type RequestGate interface {
	Wait(context.Context) error
	Observe(runmodel.RequestAttempt, time.Duration) *runmodel.ControlEvent
}

type Scratch struct {
	UserAgent                                                  string
	Client                                                     *http.Client
	Gate                                                       RequestGate
	Audit                                                      func(context.Context, runmodel.RequestAttempt) error
	RecordThrottle                                             func(context.Context, uuid.UUID, runmodel.ControlEvent) error
	Attempts                                                   int32
	Backoff                                                    time.Duration
	MaxBytes                                                   int64
	MetadataURL, ProjectURL, AssetURL, BackupURL, ThumbnailURL string
	ProjectHost                                                string
	observePause                                               func(time.Time)
}

const maxRetryAfter = 24 * time.Hour

type CheckedScratchMetadata struct {
	projectID  int64
	observedAt time.Time
	modified   *time.Time
	snapshot   json.RawMessage
	token      string
}

type metadataSnapshot struct {
	catalog.Metadata
	Stats catalog.Metrics `json:"stats"`
}

type requestKey struct {
	run     uuid.UUID
	project int64
}

type upstreamResponse struct {
	status int
	body   []byte
	code   string
}

// upstreamFailure 表示上游临时故障（连接断开、超时、5xx），只影响当前作品并按任务重试。
type upstreamFailure struct {
	Code string
}

func (e *upstreamFailure) Error() string {
	return "scratch upstream transient failure: " + e.Code
}

// transientFailure 取出上游临时故障；明确的客户端结论返回 nil，仍按原规则结算。
func (out upstreamResponse) transientFailure() *upstreamFailure {
	switch {
	case out.code == "UPSTREAM_NETWORK_ERROR", strings.HasPrefix(out.code, "UPSTREAM_HTTP_5"):
		return &upstreamFailure{Code: out.code}
	}
	return nil
}

func (s Scratch) get(ctx context.Context, key requestKey, endpoint archiveapi.EndpointKind, target, address string, check func([]byte) string) (upstreamResponse, error) {
	if s.Client == nil || s.Gate == nil || s.Audit == nil || s.Attempts <= 0 || s.MaxBytes <= 0 {
		return upstreamResponse{}, errors.New("invalid Scratch request configuration")
	}
	client := *s.Client
	// 禁止自动重定向，每一次实际尝试都必须经过限速和审计。
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	for retry := int32(0); retry < s.Attempts; retry++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
		if err != nil {
			return upstreamResponse{}, errors.New("invalid Scratch endpoint")
		}
		if s.UserAgent != "" {
			req.Header.Set("User-Agent", s.UserAgent)
		}
		_, endGate := measure(ctx, "waitGate")
		err = s.Gate.Wait(ctx)
		endGate()
		if err != nil {
			return upstreamResponse{}, err
		}
		start := time.Now()
		var firstByte atomic.Pointer[int64]
		req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{GotFirstResponseByte: func() {
			ms := time.Since(start).Milliseconds()
			firstByte.Store(&ms)
		}}))
		resp, requestErr := client.Do(req)
		out := upstreamResponse{code: "UPSTREAM_NETWORK_ERROR"}
		a := runmodel.RequestAttempt{RunID: key.run, ProjectID: key.project, EndpointKind: endpoint,
			TargetIdentifier: target, RequestedAt: start.UTC(), RetryNumber: retry}
		var delay time.Duration
		if requestErr == nil {
			out.status = resp.StatusCode
			status := int16(out.status)
			a.HTTPStatus = &status
			out.body, err = io.ReadAll(io.LimitReader(resp.Body, s.MaxBytes+1))
			resp.Body.Close()
			size := int64(len(out.body))
			a.ResponseBytes = &size
			if out.status == http.StatusTooManyRequests || out.status == http.StatusServiceUnavailable {
				delay = retryAfter(resp.Header.Get("Retry-After"), time.Now())
			}
			switch {
			case err != nil:
				out.code = "UPSTREAM_NETWORK_ERROR"
			case size > s.MaxBytes:
				out.code = "UPSTREAM_RESPONSE_TOO_LARGE"
			case out.status != http.StatusOK:
				out.code = fmt.Sprintf("UPSTREAM_HTTP_%d", out.status)
			default:
				out.code = ""
				if check != nil {
					out.code = check(out.body)
				}
			}
		}
		a.FirstByteMS = firstByte.Load()
		a.DurationMS = time.Since(start).Milliseconds()
		a.Succeeded = out.code == ""
		if !a.Succeeded {
			a.ErrorCode = &out.code
		}
		event := s.Gate.Observe(a, delay)
		var pause *RetryAfterError
		if delay > maxInlineRetryAfter {
			pause = &RetryAfterError{ResumeAt: time.Now().Add(delay)}
			if s.observePause != nil {
				s.observePause(pause.ResumeAt)
			}
		}
		auditCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		err = s.Audit(auditCtx, a)
		if err == nil && event != nil && s.RecordThrottle != nil {
			err = s.RecordThrottle(auditCtx, key.run, *event)
		}
		cancel()
		if err != nil {
			return upstreamResponse{}, fmt.Errorf("record Scratch request audit: %w", err)
		}
		if err = ctx.Err(); err != nil {
			return upstreamResponse{}, err
		}
		if pause != nil {
			return upstreamResponse{}, pause
		}
		if a.Succeeded || retry+1 == s.Attempts || out.status == http.StatusForbidden ||
			(out.status == http.StatusNotFound && endpoint == archiveapi.EndpointMetadata) {
			return out, nil
		}
		_, endRetry := measure(ctx, "waitRetry")
		timer := time.NewTimer(s.Backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			endRetry()
			return upstreamResponse{}, ctx.Err()
		case <-timer.C:
			endRetry()
		}
	}
	panic("Scratch retry budget was validated")
}

func retryAfter(value string, now time.Time) time.Duration {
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

func (s Scratch) metadata(ctx context.Context, key requestKey) (*CheckedScratchMetadata, archiveapi.CollectionResultStatus, error) {
	var metadata *CheckedScratchMetadata
	var public bool
	id := strconv.FormatInt(key.project, 10)
	out, err := s.get(ctx, key, archiveapi.EndpointMetadata, "project:"+id, strings.TrimRight(s.MetadataURL, "/")+"/"+id, func(data []byte) string {
		var wire struct {
			metadataSnapshot
			Token string `json:"project_token"`
		}
		if json.Unmarshal(data, &wire) != nil || wire.ID != key.project || wire.Public == nil {
			return "INVALID_METADATA"
		}
		public = *wire.Public
		// 只保存采集需要的字段。令牌、头像和未识别字段不会进入发布数据。
		snapshot, err := json.Marshal(wire.metadataSnapshot)
		if err != nil {
			return "INVALID_METADATA"
		}
		metadata = &CheckedScratchMetadata{wire.ID, time.Now().UTC(), wire.History.Modified, snapshot, wire.Token}
		return ""
	})
	if err != nil {
		return nil, "", err
	}
	if out.status == http.StatusNotFound || (out.code == "" && !public) {
		return nil, archiveapi.CollectionResultInaccessible, nil
	}
	if out.code != "" {
		if transient := out.transientFailure(); transient != nil {
			return nil, "", transient
		}
		return nil, archiveapi.CollectionResultFailed, nil
	}
	return metadata, "", nil
}

func (s Scratch) project(ctx context.Context, key requestKey, metadata *CheckedScratchMetadata) (upstreamResponse, error) {
	base, err := url.Parse(s.ProjectURL)
	host := s.ProjectHost
	if host == "" {
		host = "projects.scratch.mit.edu"
	}
	if err != nil || base.Scheme != "https" || !strings.EqualFold(base.Hostname(), host) ||
		base.User != nil || base.RawQuery != "" || base.ForceQuery || base.Fragment != "" {
		return upstreamResponse{}, errors.New("invalid Scratch project endpoint: expected HTTPS on the trusted project host")
	}
	id := strconv.FormatInt(key.project, 10)
	endpoint := base.JoinPath(id)
	endpoint.RawQuery = url.Values{"token": {metadata.token}}.Encode()
	return s.get(ctx, key, archiveapi.EndpointProjectFile, "project:"+id, endpoint.String(), func(data []byte) string {
		if len(data) == 0 {
			return "EMPTY_PROJECT_FILE"
		}
		return ""
	})
}
