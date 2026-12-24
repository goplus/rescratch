// Package history 按发现侧与 Archive 的只读契约补取历史指标。
package history

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

const maxPageBytes = 2 << 20
const maxPages = 100 // 每次至多 5 万条样本

type Client struct {
	BaseURL string       // Archive 内部服务地址
	HTTP    *http.Client // 由调用方注入站点授权和只读身份
}
type request struct {
	IDs    []d.ProjectID `json:"projectIds"` // 一次最多 100 个不同作品
	From   time.Time     `json:"from"`       // 含起点
	To     time.Time     `json:"to"`         // 不含终点
	Fields []string      `json:"fields"`     // 热度依赖的三个指标
	Limit  int           `json:"limit"`      // 每页最多读取的样本数
	Cursor *string       `json:"cursor"`     // 绑定原查询条件的续读位置
}
type result struct {
	Project d.ProjectID     `json:"projectId"` // 所属作品
	Status  string          `json:"status"`    // 区分无样本和不可读
	Samples []d.Observation `json:"samples"`   // 本页成功保存的样本
}
type page struct {
	Items []result `json:"items"`      // 按作品分组的历史
	Next  *string  `json:"nextCursor"` // 末页为空
}

// UnavailableProjects 仅在所有页面读完后携带其他作品的完整历史。
type UnavailableProjects struct {
	Complete map[d.ProjectID][]d.Observation
}

func (e *UnavailableProjects) Error() string                                    { return ErrUnavailable.Error() }
func (e *UnavailableProjects) Unwrap() error                                    { return ErrUnavailable }
func (e *UnavailableProjects) CompleteMetrics() map[d.ProjectID][]d.Observation { return e.Complete }

var ErrUnavailable = errors.New("archive metrics unavailable")

func (c Client) ReadMetrics(ctx context.Context, ids []d.ProjectID, from, to time.Time) (map[d.ProjectID][]d.Observation, error) {
	if c.HTTP == nil || len(ids) == 0 || len(ids) > 100 || !from.Before(to) || to.Sub(from) > 90*24*time.Hour {
		return nil, errors.New("invalid metrics request")
	}
	base, err := url.Parse(c.BaseURL)
	if err != nil || base == nil {
		return nil, errors.New("archive metrics requires an absolute HTTPS URL")
	}
	localHTTP := base.Scheme == "http" && (base.Hostname() == "localhost" || base.Hostname() == "127.0.0.1" || base.Hostname() == "::1")
	if (base.Scheme != "https" && !localHTTP) || base.Hostname() == "" || base.User != nil || base.Path != "" || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("archive metrics requires an absolute HTTPS URL")
	}
	q := request{
		IDs:    ids,
		From:   from.UTC(),
		To:     to.UTC(),
		Fields: []string{"views", "loves", "favorites"},
		Limit:  500,
	}
	seen := map[d.ProjectID]map[int64]d.Observation{}
	for _, id := range ids {
		if id <= 0 || seen[id] != nil {
			return nil, d.ErrConflict
		}
		seen[id] = map[int64]d.Observation{}
	}
	unavailable := map[d.ProjectID]bool{}
	cursors := map[string]bool{}
	out := map[d.ProjectID][]d.Observation{}
	for pageNo := 0; ; pageNo++ {
		if pageNo >= maxPages {
			return nil, fmt.Errorf("metrics page limit exceeded")
		}
		p, err := c.readPage(ctx, q)
		if err != nil {
			return nil, err
		}
		count := 0
		for _, item := range p.Items {
			id := item.Project
			if seen[id] == nil {
				return nil, d.ErrConflict
			}
			previous, exists := out[id]
			switch item.Status {
			case "unavailable":
				if len(item.Samples) != 0 {
					return nil, d.ErrConflict
				}
				unavailable[id] = true
				out[id] = nil
				continue
			case "no_samples":
				if len(item.Samples) != 0 || len(previous) > 0 {
					return nil, d.ErrConflict
				}
				out[id] = nil
			case "ok":
				if len(item.Samples) == 0 || exists && len(previous) == 0 {
					return nil, d.ErrConflict
				}
			default:
				return nil, d.ErrConflict
			}
			count += len(item.Samples)
			if count > q.Limit {
				return nil, d.ErrConflict
			}
			for _, sample := range item.Samples {
				if sample.ObservationID < 1 || sample.ObservedAt.Before(from) || !sample.ObservedAt.Before(to) {
					return nil, d.ErrConflict
				}
				for _, v := range sample.Values() {
					if v != nil && *v < 0 {
						return nil, d.ErrConflict
					}
				}
				if old, ok := seen[id][sample.ObservationID]; ok {
					if !reflect.DeepEqual(old, sample) {
						return nil, d.ErrConflict
					}
					continue
				}
				seen[id][sample.ObservationID] = sample
				out[id] = append(out[id], sample)
			}
		}
		if p.Next == nil {
			break
		}
		if *p.Next == "" || cursors[*p.Next] {
			return nil, d.ErrConflict
		}
		cursors[*p.Next] = true
		q.Cursor = p.Next
	}
	if len(out) != len(ids) {
		return nil, d.ErrConflict
	}
	for _, samples := range out {
		if !slices.IsSortedFunc(samples, func(a, b d.Observation) int { return a.ObservedAt.Compare(b.ObservedAt) }) {
			return nil, d.ErrConflict
		}
	}
	if len(unavailable) > 0 {
		for id := range unavailable {
			delete(out, id)
		}
		return nil, &UnavailableProjects{Complete: out}
	}
	return out, nil
}

func (c Client) readPage(ctx context.Context, q request) (page, error) {
	var p page
	b, err := json.Marshal(q)
	if err != nil {
		return p, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/internal/v1/catalog/metrics/batch-read", bytes.NewReader(b))
	if err != nil {
		return p, err
	}
	req.Header.Set("Content-Type", "application/json")
	client := *c.HTTP
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	res, err := client.Do(req)
	if err != nil {
		return p, err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusOK:
		raw, err := io.ReadAll(io.LimitReader(res.Body, maxPageBytes+1))
		if err != nil {
			return p, err
		}
		if len(raw) > maxPageBytes {
			return p, errors.New("metrics response too large")
		}
		err = json.Unmarshal(raw, &p)
		return p, err
	case http.StatusUnauthorized, http.StatusForbidden:
		return p, ErrUnavailable
	case http.StatusGone:
		return p, d.ErrCursorExpired
	}
	return p, fmt.Errorf("archive metrics returned status %d", res.StatusCode)
}
