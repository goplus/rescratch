package archive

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

	"github.com/goplus/rescratch/api/archivebase"
)

type RepositoryClient struct {
	Partner        bool
	Client         *http.Client
	BaseURL        string
	Token          string
	MaxObjectBytes int64
	// AllowLoopbackHTTP enables direct access to a same-host archive listener.
	AllowLoopbackHTTP bool
}

var repositoryID = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)
var objectDigest = regexp.MustCompile(`^[a-f0-9]{64}$`)
var ErrUnavailable error = &Error{Kind: Transient, Cause: errors.New("Storage temporarily unavailable")}

type responseError struct {
	operation string
	status    int
	code      string
}

func (e responseError) HTTPStatus() int { return e.status }
func (e responseError) Error() string {
	message := fmt.Sprintf("Storage %s returned HTTP %d", e.operation, e.status)
	if e.code != "" {
		return message + ": " + e.code
	}
	return message
}

func storageStatus(operation string, resp *http.Response) error {
	status := resp.StatusCode
	var problem struct{ Code string }
	_ = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&problem)
	err := responseError{operation: operation, status: status, code: problem.Code}
	if status == http.StatusTooManyRequests || status >= 500 {
		return fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	switch status {
	case http.StatusBadRequest:
		if problem.Code == "OBJECT_HASH_MISMATCH" || problem.Code == "INVALID_ARGUMENT" {
			return &Error{Kind: Conflict, Code: problem.Code, Cause: err}
		}
	case http.StatusConflict:
		if problem.Code == "REF_CONFLICT" || problem.Code == "OPERATION_MISMATCH" {
			return &Error{Kind: Conflict, Code: problem.Code, Cause: err}
		}
	case http.StatusUnauthorized:
		// 与 Catalog 客户端一致：401 是凭据问题，按可就地重试的认证失败处理。
		return &Error{Kind: Authentication, Code: "UNAUTHENTICATED", Cause: err}
	case http.StatusForbidden:
		return &Error{Kind: Permission, Code: "PERMISSION_DENIED", Cause: err}
	}
	return err
}

func closeSmallResponse(body io.ReadCloser) {
	defer body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 64<<10))
}

func (a RepositoryClient) request(ctx context.Context, method, repo, path, contentType, md5 string, body []byte) (*http.Response, error) {
	if !repositoryID.MatchString(repo) {
		return nil, &Error{Kind: Conflict, Code: "INVALID_ARGUMENT", Cause: errors.New("invalid Storage repository ID")}
	}
	return a.ServiceRequest(ctx, method, "/internal/v1/repos/"+repo+path, contentType, md5, body)
}

// ServiceRequest sends an authenticated request to a private endpoint of the configured Git Server.
func (a RepositoryClient) ServiceRequest(ctx context.Context, method, path, contentType, md5 string, body []byte) (*http.Response, error) {
	return a.send(ctx, method, path, contentType, md5, bytes.NewReader(body), int64(len(body)))
}

func (a RepositoryClient) send(ctx context.Context, method, path, contentType, md5 string, body io.Reader, size int64) (*http.Response, error) {
	if a.Client == nil || a.Token == "" || !strings.HasPrefix(path, "/internal/v1/") {
		return nil, errors.New("invalid Git Server request configuration")
	}
	base, err := url.Parse(a.BaseURL)
	if err != nil || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return nil, errors.New("invalid Storage base URL")
	}
	if base.Scheme != "https" && !(a.AllowLoopbackHTTP && base.Scheme == "http" && (strings.EqualFold(base.Hostname(), "localhost") || net.ParseIP(base.Hostname()).IsLoopback())) {
		return nil, errors.New("Storage requires HTTPS")
	}
	if a.Partner {
		if !strings.HasPrefix(path, "/internal/v1/repos/") && !strings.HasPrefix(path, "/internal/v1/imports/") {
			return nil, errors.New("unsupported partner operation")
		}
		path = "/internal/v1/partner/" + strings.TrimPrefix(path, "/internal/v1/")
	}
	endpoint := strings.TrimRight(base.String(), "/") + path
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return nil, errors.New("invalid Storage endpoint")
	}
	req.Header.Set("Authorization", "Bearer "+a.Token)
	req.ContentLength = size
	if size == 0 {
		req.Body = http.NoBody
	}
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
		code := "CONNECTION_ERROR"
		var network net.Error
		if errors.As(err, &network) && network.Timeout() {
			code = "TIMEOUT"
		}
		return nil, &Error{Kind: Transient, Code: code, Cause: ErrUnavailable}
	}
	return resp, nil
}

func (a RepositoryClient) EnsureRepo(ctx context.Context, repo string) error {
	resp, err := a.request(ctx, http.MethodPut, repo, "", "", "", nil)
	if err != nil {
		return err
	}
	defer closeSmallResponse(resp.Body)
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated {
		return nil
	}
	return storageStatus("create repository", resp)
}

func (a RepositoryClient) Check(ctx context.Context, repo, algorithm, digest string) (Object, bool, error) {
	want := ObjectQuery{Algorithm: archivebase.HashAlgorithm(algorithm), Digest: digest}
	body, err := json.Marshal(ObjectCheckRequest{Objects: []ObjectQuery{want}})
	if err != nil {
		return Object{}, false, err
	}
	resp, err := a.request(ctx, http.MethodPost, repo, "/objects/check", "application/json", "", body)
	if err != nil {
		return Object{}, false, err
	}
	if resp.StatusCode != http.StatusOK {
		defer closeSmallResponse(resp.Body)
		return Object{}, false, storageStatus("object check", resp)
	}
	defer resp.Body.Close()
	const maxCheckResponseBytes = 64 << 10
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxCheckResponseBytes+1))
	if err != nil {
		if ctx.Err() != nil {
			return Object{}, false, ctx.Err()
		}
		return Object{}, false, fmt.Errorf("%w: read object check response: %w", ErrUnavailable, err)
	}
	if len(data) > maxCheckResponseBytes {
		return Object{}, false, &Error{Kind: Transient, Code: "INVALID_RESPONSE", Cause: errors.New("Storage object check response exceeds read limit")}
	}
	var result ObjectCheckResponse
	if err := json.Unmarshal(data, &result); err != nil {
		return Object{}, false, &Error{Kind: Transient, Code: "INVALID_RESPONSE", Cause: errors.New("invalid Storage object check response")}
	}
	if len(result.Available) == 1 && len(result.Missing) == 0 {
		item := result.Available[0]
		if item.ObjectQuery == want && objectDigest.MatchString(item.SHA256) && item.Size >= 0 &&
			(algorithm != "sha256" || item.SHA256 == digest) {
			return item.Object, true, nil
		}
	}
	if len(result.Available) == 0 && len(result.Missing) == 1 && result.Missing[0] == want {
		return Object{}, false, nil
	}
	return Object{}, false, &Error{Kind: Transient, Code: "INVALID_RESPONSE", Cause: errors.New("unexpected Storage object check result")}
}

// OpenObject streams the verified object. The caller owns the body and must
// treat a short read as a failed download, even after an HTTP 200.
func (a RepositoryClient) OpenObject(ctx context.Context, repo, digest string) (io.ReadCloser, int64, error) {
	if !objectDigest.MatchString(digest) {
		return nil, 0, errors.New("invalid Storage object digest")
	}
	resp, err := a.request(ctx, http.MethodGet, repo, "/objects/"+digest, "", "", nil)
	if err != nil {
		return nil, 0, err
	}
	if resp.StatusCode != http.StatusOK {
		defer closeSmallResponse(resp.Body)
		return nil, 0, storageStatus("object read", resp)
	}
	return resp.Body, resp.ContentLength, nil
}

func (a RepositoryClient) Read(ctx context.Context, repo, digest string) ([]byte, bool, error) {
	if a.MaxObjectBytes <= 0 {
		return nil, false, errors.New("invalid Storage object read")
	}
	body, _, err := a.OpenObject(ctx, repo, digest)
	if err != nil {
		var failure responseError
		if errors.As(err, &failure) && failure.status == http.StatusNotFound {
			return nil, false, nil
		}
		return nil, false, err
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, a.MaxObjectBytes+1))
	if err != nil {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		return nil, false, fmt.Errorf("%w: read object response: %w", ErrUnavailable, err)
	}
	if int64(len(data)) > a.MaxObjectBytes {
		return nil, false, &Error{Kind: Conflict, Code: "OBJECT_TOO_LARGE", Cause: errors.New("Storage object exceeds read limit")}
	}
	return data, true, nil
}

func (a RepositoryClient) Put(ctx context.Context, repo string, object Object, md5 string, data []byte) error {
	if object.Size != int64(len(data)) {
		return errors.New("invalid Storage upload object")
	}
	return a.Upload(ctx, repo, object, md5, bytes.NewReader(data))
}

// Upload streams a known-length file. Storage verifies its digests before registration.
func (a RepositoryClient) Upload(ctx context.Context, repo string, object Object, md5 string, r io.Reader) error {
	if !repositoryID.MatchString(repo) || !objectDigest.MatchString(object.SHA256) || object.Size < 0 || r == nil {
		return errors.New("invalid Storage upload object")
	}
	resp, err := a.send(ctx, http.MethodPut, "/internal/v1/repos/"+repo+"/objects/"+object.SHA256, "application/octet-stream", md5, io.LimitReader(r, object.Size), object.Size)
	if err != nil {
		return err
	}
	defer closeSmallResponse(resp.Body)
	if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	return storageStatus("object upload", resp)
}

type ImportResult struct {
	RepoID        string `json:"repoId"`
	CommitID      string `json:"commitId"`
	SourceVersion string `json:"sourceVersion"`
}

func (a RepositoryClient) ImportProject(ctx context.Context, id int64, version, key string) (ImportResult, error) {
	var result ImportResult
	if !a.Partner || id <= 0 || !repositoryID.MatchString(key) || len(key) > 128 || (version != "" && !objectDigest.MatchString(version)) {
		return result, errors.New("invalid partner import request")
	}
	body, err := json.Marshal(struct {
		ProjectID int64  `json:"projectId"`
		Version   string `json:"versionId,omitempty"`
	}{id, version})
	if err != nil {
		return result, err
	}
	resp, err := a.ServiceRequest(ctx, http.MethodPut, "/internal/v1/imports/"+key, "application/json", "", body)
	if err != nil {
		return result, err
	}
	defer closeSmallResponse(resp.Body)
	if resp.StatusCode != 200 && resp.StatusCode != 201 {
		return result, storageStatus("repository import", resp)
	}
	if err = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&result); err != nil {
		return result, err
	}
	if !repositoryID.MatchString(result.RepoID) || !repositoryID.MatchString(result.CommitID) || !objectDigest.MatchString(result.SourceVersion) || (version != "" && result.SourceVersion != version) {
		return result, errors.New("invalid import receipt")
	}
	return result, nil
}
