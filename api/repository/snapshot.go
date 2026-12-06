package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/goplus/rescratch/model"
)

func decodeSnapshotResponse(resp *http.Response, out any) error {
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		var problem struct{ Code string }
		_ = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&problem)
		return fmt.Errorf("%w: %s", storageStatus("snapshot", resp.StatusCode), problem.Code)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(out)
}

func (a RepositoryClient) Head(ctx context.Context, repo string) (*string, error) {
	resp, err := a.request(ctx, http.MethodGet, repo, "/refs/heads/main", "", "", nil)
	if err != nil {
		return nil, err
	}
	var head struct{ CommitID json.RawMessage }
	if err := decodeSnapshotResponse(resp, &head); err != nil {
		return nil, err
	}
	if string(head.CommitID) == "null" {
		return nil, nil
	}
	var id string
	if json.Unmarshal(head.CommitID, &id) != nil || !repositoryID.MatchString(id) {
		return nil, errors.New("missing or invalid main commit ID")
	}
	return &id, nil
}

func (a RepositoryClient) Files(ctx context.Context, repo, commit string) ([]model.RepositoryFile, error) {
	if !repositoryID.MatchString(commit) {
		return nil, errors.New("invalid commit ID")
	}
	resp, err := a.request(ctx, http.MethodGet, repo, "/commits/"+commit+"/files", "", "", nil)
	if err != nil {
		return nil, err
	}
	var result struct{ Files []model.RepositoryFile }
	if err := decodeSnapshotResponse(resp, &result); err != nil {
		return nil, err
	}
	if result.Files == nil {
		return nil, errors.New("missing snapshot files")
	}
	return result.Files, nil
}

func (a RepositoryClient) OpenFile(ctx context.Context, repo, commit, path string) (io.ReadCloser, error) {
	if !repositoryID.MatchString(commit) {
		return nil, errors.New("invalid commit ID")
	}
	resp, err := a.request(ctx, http.MethodGet, repo, "/commits/"+commit+"/file?path="+url.QueryEscape(path), "", "", nil)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		closeSmallResponse(resp.Body)
		return nil, storageStatus("file", resp.StatusCode)
	}
	return resp.Body, nil
}

func (a RepositoryClient) CommitMain(ctx context.Context, repo, operation string, parent *string, files []model.RepositoryFile, message string) (string, error) {
	if !repositoryID.MatchString(operation) {
		return "", errors.New("invalid operation ID")
	}
	head, err := json.Marshal(parent)
	if err != nil {
		return "", err
	}
	request := CommitRequest{Mode: model.CommitModeMain, ExpectedHead: head, Message: &message}
	if files != nil {
		request.Files = make([]CommitFile, len(files))
		for i, file := range files {
			request.Files[i] = CommitFile{Path: file.Path, SHA256: file.SHA256, Size: &files[i].Size}
		}
	}
	body, err := json.Marshal(request)
	if err != nil {
		return "", err
	}
	resp, err := a.request(ctx, http.MethodPut, repo, "/operations/"+operation, "application/json", "", body)
	if err != nil {
		return "", err
	}
	var receipt CommitReceipt
	if err = decodeSnapshotResponse(resp, &receipt); err != nil {
		return "", err
	}
	if receipt.OperationID != operation || !repositoryID.MatchString(receipt.CommitID) {
		return "", errors.New("invalid commit receipt")
	}
	return receipt.CommitID, nil
}
