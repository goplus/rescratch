package archive

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
)

// UploadIntent identifies immutable content across retries, including a different executor.
type UploadIntent struct {
	Repo   string `json:"repo,omitempty"`
	Member string `json:"member"`
	Kind   string `json:"kind"`
	SHA256 string `json:"sha256"`
	MD5    string `json:"md5,omitempty"`
	Size   int64  `json:"size"`
}
type UploadGrant struct {
	State    string `json:"state"`
	ID       string `json:"id,omitempty"`
	Endpoint string `json:"endpoint,omitempty"`
	Key      string `json:"key,omitempty"`
	Token    string `json:"token,omitempty"`
}
type UploadConfirmation struct {
	Repo string `json:"repo,omitempty"`
	ID   string `json:"id"`
}

func (a RepositoryClient) PrepareUpload(ctx context.Context, repo string, items []UploadIntent) ([]UploadGrant, error) {
	return a.uploadControl(ctx, repo, "prepare", items, len(items))
}
func (a RepositoryClient) CompleteUpload(ctx context.Context, repo string, items []UploadConfirmation) ([]UploadGrant, error) {
	return a.uploadControl(ctx, repo, "complete", items, len(items))
}
func (a RepositoryClient) uploadControl(ctx context.Context, repo, path string, items any, n int) ([]UploadGrant, error) {
	if repo != "" && !repositoryID.MatchString(repo) || n < 1 || n > 64 {
		return nil, ErrUnavailable
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return nil, err
	}
	route := "/internal/v1/repos/uploads/" + path
	if repo != "" {
		route = "/internal/v1/repos/" + repo + "/objects/" + path
	}
	resp, err := a.ServiceRequest(ctx, http.MethodPost, route, "application/json", "", raw)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, storageStatus(path, resp)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var result []UploadGrant
	if err != nil || json.Unmarshal(data, &result) != nil || len(result) != n {
		return nil, ErrUnavailable
	}
	return result, nil
}
