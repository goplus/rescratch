package collection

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
	"regexp"
	"strings"
)

type HTTPArchive struct {
	Client         *http.Client
	BaseURL        string
	Token          string
	MaxObjectBytes int64
}

var repositoryID = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)
var objectDigest = regexp.MustCompile(`^[a-f0-9]{64}$`)

func (a HTTPArchive) request(ctx context.Context, method, repo, path, contentType, md5 string, body []byte) (*http.Response, error) {
	if a.Client == nil || a.Token == "" || !repositoryID.MatchString(repo) {
		return nil, errors.New("invalid Storage request configuration")
	}
	base, err := url.Parse(a.BaseURL)
	if err != nil || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("invalid Storage base URL")
	}
	// 仅离线回环测试允许 HTTP，服务令牌在其余场景通过 HTTPS 传输。
	if base.Scheme != "https" && (base.Scheme != "http" || !net.ParseIP(base.Hostname()).IsLoopback()) {
		return nil, errors.New("Storage requires HTTPS")
	}
	endpoint := strings.TrimRight(base.String(), "/") + "/internal/v1/repos/" + repo + path
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, errors.New("invalid Storage endpoint")
	}
	req.Header.Set("Authorization", "Bearer "+a.Token)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if md5 != "" {
		req.Header.Set("X-Content-MD5", md5)
	}
	client := *a.Client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("Storage request failed")
	}
	return resp, nil
}

func (a HTTPArchive) EnsureRepo(ctx context.Context, repo string) error {
	resp, err := a.request(ctx, http.MethodPut, repo, "", "", "", nil)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
		return nil
	}
	return fmt.Errorf("Storage create repository returned HTTP %d", resp.StatusCode)
}

func (a HTTPArchive) Check(ctx context.Context, repo, algorithm, digest string) (Object, bool, error) {
	type query struct {
		Algorithm string `json:"algorithm"`
		Digest    string `json:"digest"`
	}
	body, err := json.Marshal(struct {
		Objects []query `json:"objects"`
	}{[]query{{algorithm, digest}}})
	if err != nil {
		return Object{}, false, err
	}
	resp, err := a.request(ctx, http.MethodPost, repo, "/objects/check", "application/json", "", body)
	if err != nil {
		return Object{}, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return Object{}, false, fmt.Errorf("Storage object check returned HTTP %d", resp.StatusCode)
	}
	var result struct {
		Available []struct {
			query
			Object
		} `json:"available"`
		Missing []query `json:"missing"`
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&result); err != nil {
		return Object{}, false, errors.New("invalid Storage object check response")
	}
	want := query{algorithm, digest}
	if len(result.Available) == 1 && len(result.Missing) == 0 {
		item := result.Available[0]
		if item.query == want && objectDigest.MatchString(item.SHA256) && item.Size >= 0 &&
			(algorithm != "sha256" || item.SHA256 == digest) {
			return item.Object, true, nil
		}
	}
	if len(result.Available) == 0 && len(result.Missing) == 1 && result.Missing[0] == want {
		return Object{}, false, nil
	}
	return Object{}, false, errors.New("unexpected Storage object check result")
}

func (a HTTPArchive) Read(ctx context.Context, repo, digest string) ([]byte, bool, error) {
	if !objectDigest.MatchString(digest) || a.MaxObjectBytes <= 0 {
		return nil, false, errors.New("invalid Storage object read")
	}
	resp, err := a.request(ctx, http.MethodGet, repo, "/objects/"+digest, "", "", nil)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, false, fmt.Errorf("Storage object read returned HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, a.MaxObjectBytes+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(data)) > a.MaxObjectBytes {
		return nil, false, errors.New("Storage object exceeds read limit")
	}
	return data, true, nil
}

func (a HTTPArchive) Put(ctx context.Context, repo string, object Object, md5 string, data []byte) error {
	if !objectDigest.MatchString(object.SHA256) || object.Size != int64(len(data)) {
		return errors.New("invalid Storage upload object")
	}
	resp, err := a.request(ctx, http.MethodPut, repo, "/objects/"+object.SHA256, "application/octet-stream", md5, data)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	return fmt.Errorf("Storage object upload returned HTTP %d", resp.StatusCode)
}
