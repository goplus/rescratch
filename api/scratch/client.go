// Package scratch provides the small Scratch HTTP client used by the new Executor.
package scratch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const defaultMaxBytes int64 = 64 << 20

type Config struct {
	MetadataURL string
	ProjectURL  string
	AssetURL    string
	HTTP        *http.Client
	MaxBytes    int64
}

type Client struct {
	metadataURL string
	projectURL  string
	assetURL    string
	http        *http.Client
	maxBytes    int64
}

func NewClient(cfg Config) (*Client, error) {
	metadata, err := validateBaseURL(cfg.MetadataURL)
	if err != nil {
		return nil, fmt.Errorf("metadata URL: %w", err)
	}
	project, err := validateBaseURL(cfg.ProjectURL)
	if err != nil {
		return nil, fmt.Errorf("project URL: %w", err)
	}
	asset, err := validateBaseURL(cfg.AssetURL)
	if err != nil {
		return nil, fmt.Errorf("asset URL: %w", err)
	}
	if cfg.HTTP == nil {
		return nil, errors.New("Scratch HTTP client is required")
	}
	maxBytes := cfg.MaxBytes
	if maxBytes == 0 {
		maxBytes = defaultMaxBytes
	}
	if maxBytes < 1 {
		return nil, errors.New("Scratch max bytes must be positive")
	}
	httpClient := *cfg.HTTP
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{metadataURL: metadata, projectURL: project, assetURL: asset, http: &httpClient, maxBytes: maxBytes}, nil
}

// Meta fetches the raw Scratch project metadata JSON.
func (c *Client) Meta(ctx context.Context, projectID int64) (json.RawMessage, error) {
	if projectID <= 0 {
		return nil, errors.New("Scratch project ID must be positive")
	}
	return c.get(ctx, strings.TrimRight(c.metadataURL, "/")+"/"+strconv.FormatInt(projectID, 10))
}

// ProjectJSON fetches project.json using the token returned by Meta.
func (c *Client) ProjectJSON(ctx context.Context, projectID int64, projectToken string) ([]byte, error) {
	if projectID <= 0 {
		return nil, errors.New("Scratch project ID must be positive")
	}
	if strings.TrimSpace(projectToken) == "" {
		return nil, errors.New("Scratch project token is required")
	}
	base := strings.TrimRight(c.projectURL, "/") + "/" + strconv.FormatInt(projectID, 10)
	u, err := url.Parse(base)
	if err != nil {
		return nil, errors.New("invalid Scratch project endpoint")
	}
	query := u.Query()
	query.Set("token", projectToken)
	u.RawQuery = query.Encode()
	return c.get(ctx, u.String())
}

// Asset fetches one Scratch asset by its md5ext name.
func (c *Client) Asset(ctx context.Context, md5ext string) ([]byte, error) {
	if !validAssetName(md5ext) {
		return nil, errors.New("invalid Scratch asset name")
	}
	return c.get(ctx, strings.TrimRight(c.assetURL, "/")+"/"+md5ext+"/get/")
}

func (c *Client) get(ctx context.Context, address string) ([]byte, error) {
	if c == nil || c.http == nil || c.maxBytes <= 0 {
		return nil, errors.New("invalid Scratch client")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json, application/octet-stream")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, c.maxBytes+1))
	if readErr != nil {
		return nil, readErr
	}
	if int64(len(body)) > c.maxBytes {
		return nil, errors.New("Scratch response too large")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &Error{Status: resp.StatusCode, Body: body}
	}
	return body, nil
}

type Error struct {
	Status int
	Body   []byte
}

func (e *Error) Error() string {
	if e == nil {
		return "Scratch request failed"
	}
	return fmt.Sprintf("Scratch HTTP %d", e.Status)
}

func validateBaseURL(raw string) (string, error) {
	u, err := url.Parse(strings.TrimRight(raw, "/"))
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))) {
		return "", errors.New("must be an HTTPS URL or a loopback HTTP URL")
	}
	return strings.TrimRight(raw, "/"), nil
}

func validAssetName(name string) bool {
	if len(name) < 34 || strings.ContainsAny(name, "/\\?#") {
		return false
	}
	for i := 0; i < 32; i++ {
		if !((name[i] >= '0' && name[i] <= '9') || (name[i] >= 'a' && name[i] <= 'f')) {
			return false
		}
	}
	return name[32] == '.' && len(name) > 33
}
