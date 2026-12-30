// Package storage provides the small Archive/Storage client used by the new Executor.
package storage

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
	"path"
	"regexp"
	"strings"
)

const reposPath = "/internal/v1/repos"

var identifierPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

type Client struct {
	baseURL string
	token   string
	http    *http.Client
}

func NewClient(baseURL, token string, httpClient *http.Client) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(baseURL, "/"))
	if err != nil || u.Hostname() == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && !(u.Scheme == "http" && (u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()))) {
		return nil, errors.New("invalid storage URL")
	}
	if strings.TrimSpace(token) == "" || strings.ContainsAny(token, " \t\r\n") || httpClient == nil {
		return nil, errors.New("invalid storage token or HTTP client")
	}
	c := *httpClient
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{baseURL: strings.TrimRight(baseURL, "/"), token: token, http: &c}, nil
}

type Repo struct {
	RepoID  string `json:"repoId"`
	KodoURL string `json:"kodoUrl,omitempty"`
}

// CreateRepo creates a repository and passes the project metadata to Storage.
// Storage assigns the repository ID and returns its Kodo upload address.
func (c *Client) CreateRepo(ctx context.Context, metadata json.RawMessage) (Repo, error) {
	body := struct {
		Metadata json.RawMessage `json:"metadata,omitempty"`
	}{Metadata: metadata}
	var out Repo
	if err := c.call(ctx, http.MethodPost, reposPath, body, &out); err != nil {
		return Repo{}, err
	}
	if err := validateIdentifier(out.RepoID); err != nil || out.KodoURL == "" {
		return Repo{}, errors.New("invalid Storage create repository response")
	}
	return out, nil
}

// GetRepo returns repository information, including the Kodo upload address.
func (c *Client) GetRepo(ctx context.Context, repoID string) (Repo, error) {
	if err := validateIdentifier(repoID); err != nil {
		return Repo{}, err
	}
	var out Repo
	err := c.call(ctx, http.MethodGet, reposPath+"/"+url.PathEscape(repoID), nil, &out)
	if err == nil && out.RepoID == "" {
		out.RepoID = repoID
	}
	return out, err
}

type File struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

type UpdateRequest struct {
	OperationID  string          `json:"operationId"`
	ExpectedHead *string         `json:"expectedHead"`
	Files        []File          `json:"files"`
	Message      string          `json:"message,omitempty"`
	Metadata     json.RawMessage `json:"metadata,omitempty"`
}

type UpdateResponse struct {
	OperationID      string  `json:"operationId"`
	CommitID         string  `json:"commitId"`
	TreeDigest       string  `json:"treeDigest,omitempty"`
	Ref              *string `json:"ref,omitempty"`
	PreviousCommitID *string `json:"previousCommitId,omitempty"`
}

// UpdateRepo records the immutable file list and advances the repository head.
func (c *Client) UpdateRepo(ctx context.Context, repoID string, in UpdateRequest) (UpdateResponse, error) {
	if err := validateIdentifier(repoID); err != nil {
		return UpdateResponse{}, err
	}
	if err := validateIdentifier(in.OperationID); err != nil {
		return UpdateResponse{}, errors.New("invalid operation ID")
	}
	var out UpdateResponse
	err := c.call(ctx, http.MethodPut, reposPath+"/"+url.PathEscape(repoID)+"/operations/"+url.PathEscape(in.OperationID), in, &out)
	if err == nil && out.OperationID == "" {
		out.OperationID = in.OperationID
	}
	return out, err
}

// UploadArchiveFile uploads one archive file to the Kodo address returned by GetRepo.
// The data path deliberately does not send the Storage bearer token.
func (c *Client) UploadArchiveFile(ctx context.Context, repoID, objectKey string, body io.Reader, size int64) error {
	if err := validateIdentifier(repoID); err != nil {
		return err
	}
	if strings.TrimSpace(objectKey) == "" || strings.ContainsAny(objectKey, "\\?#") || body == nil || size < 0 {
		return errors.New("invalid archive upload")
	}
	repo, err := c.GetRepo(ctx, repoID)
	if err != nil {
		return err
	}
	if repo.KodoURL == "" {
		return errors.New("storage repository has no Kodo URL")
	}
	endpoint, err := appendObjectKey(repo.KodoURL, objectKey)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, body)
	if err != nil {
		return err
	}
	req.ContentLength = size
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusNoContent {
		return &Error{Status: resp.StatusCode}
	}
	return nil
}

func (c *Client) call(ctx context.Context, method, endpoint string, input, output any) error {
	if c == nil || c.http == nil || c.baseURL == "" || c.token == "" {
		return errors.New("invalid storage client")
	}
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+endpoint, body)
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
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20+1))
	if err != nil {
		return err
	}
	if len(data) > 1<<20 {
		return errors.New("storage response too large")
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return decodeError(resp.StatusCode, data)
	}
	if output == nil || len(data) == 0 {
		return nil
	}
	if err := json.Unmarshal(data, output); err != nil {
		return fmt.Errorf("invalid storage response: %w", err)
	}
	return nil
}

type Error struct {
	Status  int
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

func (e *Error) Error() string {
	if e == nil {
		return "storage request failed"
	}
	if e.Code == "" {
		return fmt.Sprintf("storage HTTP %d", e.Status)
	}
	return fmt.Sprintf("storage HTTP %d (%s): %s", e.Status, e.Code, e.Message)
}

func decodeError(status int, data []byte) error {
	var out Error
	if json.Unmarshal(data, &out) != nil {
		out.Message = strings.TrimSpace(string(data))
	}
	out.Status = status
	return &out
}

func validateIdentifier(value string) error {
	if !identifierPattern.MatchString(value) {
		return errors.New("invalid storage identifier")
	}
	return nil
}

func appendObjectKey(raw, objectKey string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" && u.Scheme != "http" || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
		return "", errors.New("invalid Kodo URL")
	}
	if u.Path != "" && !strings.HasSuffix(u.Path, "/") {
		return "", errors.New("Kodo URL must be an upload base URL")
	}
	u.Path = path.Join(u.Path, objectKey)
	return u.String(), nil
}
