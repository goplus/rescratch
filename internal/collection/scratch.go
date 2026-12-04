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
	"github.com/goplus/rescratch/model"
)

type RequestGate interface {
	Wait(context.Context) error
	Observe(model.RequestAttempt, time.Duration) *model.ControlEvent
}

type Scratch struct {
	UserAgent                                                  string
	Client                                                     *http.Client
	Gate                                                       RequestGate
	Audit                                                      func(context.Context, model.RequestAttempt) error
	RecordThrottle                                             func(context.Context, uuid.UUID, model.ControlEvent) error
	Attempts                                                   int32
	Backoff                                                    time.Duration
	MaxBytes                                                   int64
	MetadataURL, ProjectURL, AssetURL, BackupURL, ThumbnailURL string
	ProjectHost                                                string
	EndpointGates                                              map[model.EndpointKind]RequestGate
	PauseOnRateLimit                                           bool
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
	ID           int64  `json:"id"`
	Public       *bool  `json:"public"`
	Title        string `json:"title"`
	Description  string `json:"description"`
	Instructions string `json:"instructions"`
	History      struct {
		Created  *time.Time `json:"created"`
		Modified *time.Time `json:"modified"`
		Shared   *time.Time `json:"shared"`
	} `json:"history"`
	Author struct {
		ID       *int64 `json:"id"`
		Username string `json:"username"`
	} `json:"author"`
	Remix *struct {
		Parent *int64 `json:"parent"`
		Root   *int64 `json:"root"`
	} `json:"remix,omitempty"`
	Stats struct {
		Views     *int64 `json:"views"`
		Loves     *int64 `json:"loves"`
		Favorites *int64 `json:"favorites"`
		Remixes   *int64 `json:"remixes"`
		Comments  *int64 `json:"comments"`
	} `json:"stats"`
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

func (s Scratch) get(ctx context.Context, key requestKey, endpoint model.EndpointKind, target, address string, check func([]byte) string) (upstreamResponse, error) {
	gate := s.EndpointGates[endpoint]
	if gate == nil {
		gate = s.Gate
	}
	if s.Client == nil || gate == nil || s.Audit == nil || s.Attempts <= 0 || s.MaxBytes <= 0 {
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
		if err = gate.Wait(ctx); err != nil {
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
		a := model.RequestAttempt{RunID: key.run, ProjectID: key.project, EndpointKind: endpoint,
			TargetIdentifier: target, RequestedAt: start.UTC(), RetryNumber: retry}
		var delay time.Duration
		var pause *RetryAfterError
		if requestErr == nil {
			out.status = resp.StatusCode
			status := int16(out.status)
			a.HTTPStatus = &status
			if out.status == http.StatusTooManyRequests || out.status == http.StatusServiceUnavailable {
				delay = retryAfter(resp.Header.Get("Retry-After"), time.Now())
			}
			if s.PauseOnRateLimit && out.status == http.StatusTooManyRequests {
				pause = &RetryAfterError{ResumeAt: time.Now().Add(delay)}
				if s.observePause != nil {
					s.observePause(pause.ResumeAt)
				}
			}
			out.body, err = io.ReadAll(io.LimitReader(resp.Body, s.MaxBytes+1))
			resp.Body.Close()
			size := int64(len(out.body))
			a.ResponseBytes = &size
			switch {
			case pause != nil:
				out.code = "UPSTREAM_HTTP_429"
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
		event := gate.Observe(a, delay)
		if pause == nil && delay > maxInlineRetryAfter {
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
			err = fmt.Errorf("record Scratch request audit: %w", err)
			if pause != nil {
				err = errors.Join(pause, err)
			}
			return upstreamResponse{}, err
		}
		if pause != nil {
			return upstreamResponse{}, pause
		}
		if err = ctx.Err(); err != nil {
			return upstreamResponse{}, err
		}
		if a.Succeeded || retry+1 == s.Attempts || out.status == http.StatusForbidden ||
			(out.status == http.StatusNotFound && endpoint == model.EndpointMetadata) {
			return out, nil
		}
		timer := time.NewTimer(s.Backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return upstreamResponse{}, ctx.Err()
		case <-timer.C:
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

func (s Scratch) metadata(ctx context.Context, key requestKey) (*CheckedScratchMetadata, model.CollectionResultStatus, error) {
	var metadata *CheckedScratchMetadata
	var public bool
	id := strconv.FormatInt(key.project, 10)
	out, err := s.get(ctx, key, model.EndpointMetadata, "project:"+id, strings.TrimRight(s.MetadataURL, "/")+"/"+id, func(data []byte) string {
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
		return nil, model.CollectionResultInaccessible, nil
	}
	if out.code != "" {
		return nil, model.CollectionResultFailed, nil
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
	return s.get(ctx, key, model.EndpointProjectFile, "project:"+id, endpoint.String(), func(data []byte) string {
		if len(data) == 0 {
			return "EMPTY_PROJECT_FILE"
		}
		return ""
	})
}
