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
)

// ServiceURL accepts HTTPS endpoints and local HTTP behind the deployment TLS proxy.
func ServiceURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("invalid private service URL")
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback())) {
		return nil, errors.New("a private service requires HTTPS or loopback HTTP")
	}
	return u, nil
}

func Submit(ctx context.Context, client *http.Client, baseURL, token string, request SubmitRequest) (Run, error) {
	if _, err := ServiceURL(baseURL); err != nil {
		return Run{}, err
	}
	if client == nil || token == "" {
		return Run{}, errors.New("missing scheduler client or token")
	}
	body, err := json.Marshal(request)
	if err != nil {
		return Run{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(baseURL, "/")+RunsPath, bytes.NewReader(body))
	if err != nil {
		return Run{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	private := *client
	private.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := private.Do(req)
	if err != nil {
		return Run{}, err
	}
	defer resp.Body.Close()
	var run Run
	dec := json.NewDecoder(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != 200 && resp.StatusCode != 202 {
		var failure struct {
			Code      string `json:"code"`
			RequestID string `json:"requestId"`
		}
		_ = dec.Decode(&failure)
		return run, fmt.Errorf("Sync returned HTTP %d (%s, request %s)", resp.StatusCode, failure.Code, failure.RequestID)
	}
	err = dec.Decode(&run)
	return run, err
}
