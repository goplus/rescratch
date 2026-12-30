// Package storage provides the small Archive client used by the new Executor.
// It wraps the existing Archive repository and Catalog HTTP contracts.
package storage

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	archiveapi "github.com/goplus/rescratch/api/archive"
)

// These aliases keep the Storage SDK at the service boundary while reusing the
// Archive wire types that are already shared with the server.
type Object = archiveapi.Object
type ObjectQuery = archiveapi.ObjectQuery
type AvailableObject = archiveapi.AvailableObject
type UploadIntent = archiveapi.UploadIntent
type UploadGrant = archiveapi.UploadGrant
type UploadConfirmation = archiveapi.UploadConfirmation
type RepositoryFile = archiveapi.RepositoryFile
type Metadata = archiveapi.Metadata
type Metrics = archiveapi.Metrics
type Provenance = archiveapi.Provenance
type Source = archiveapi.Source
type Asset = archiveapi.Asset
type Snapshot = archiveapi.Snapshot
type RequestSummary = archiveapi.RequestSummary
type Publication = archiveapi.Publication
type Receipt = archiveapi.Receipt
type Error = archiveapi.Error

var ErrUnavailable = archiveapi.ErrUnavailable

type Client struct {
	repository archiveapi.RepositoryClient
	catalog    archiveapi.Client
}

// NewClient creates a client for the current Archive HTTP API. The same
// authenticated HTTP client is used for repository and Catalog requests so the
// caller can inject the HPLB transport.
func NewClient(baseURL, token string, httpClient *http.Client) (*Client, error) {
	base, err := validateBaseURL(baseURL)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(token) == "" || strings.ContainsAny(token, " \t\r\n") || httpClient == nil {
		return nil, errors.New("invalid storage token or HTTP client")
	}
	client := *httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	repository := archiveapi.RepositoryClient{Client: &client, BaseURL: base, Token: token}
	return &Client{repository: repository, catalog: archiveapi.Client{Repository: repository}}, nil
}

// RepoID returns the deterministic repository assigned to a Scratch project.
func (c *Client) RepoID(ctx context.Context, projectID int64) (string, error) {
	if c == nil {
		return "", errors.New("invalid storage client")
	}
	return c.catalog.RepoID(ctx, projectID)
}

// EnsureRepo creates the repository when it does not exist. The caller must
// provide the repository ID returned by RepoID.
func (c *Client) EnsureRepo(ctx context.Context, repoID string) error {
	if c == nil {
		return errors.New("invalid storage client")
	}
	return c.repository.EnsureRepo(ctx, repoID)
}

// Check finds one object in a repository by its digest.
func (c *Client) Check(ctx context.Context, repoID, algorithm, digest string) (Object, bool, error) {
	if c == nil {
		return Object{}, false, errors.New("invalid storage client")
	}
	return c.repository.Check(ctx, repoID, algorithm, digest)
}

// CheckObjects finds multiple objects in one request.
func (c *Client) CheckObjects(ctx context.Context, repoID string, queries []ObjectQuery) (map[ObjectQuery]Object, error) {
	if c == nil {
		return nil, errors.New("invalid storage client")
	}
	return c.repository.CheckObjects(ctx, repoID, queries)
}

// Upload streams one object through Archive. Archive verifies its digest and
// registers it in the repository.
func (c *Client) Upload(ctx context.Context, repoID string, object Object, md5 string, body io.Reader) error {
	if c == nil {
		return errors.New("invalid storage client")
	}
	return c.repository.Upload(ctx, repoID, object, md5, body)
}

// PrepareUpload obtains per-object direct-upload grants. The returned grant
// may request a normal Archive proxy upload or an external Kodo upload.
func (c *Client) PrepareUpload(ctx context.Context, repoID string, items []UploadIntent) ([]UploadGrant, error) {
	if c == nil {
		return nil, errors.New("invalid storage client")
	}
	return c.repository.PrepareUpload(ctx, repoID, items)
}

// CompleteUpload confirms direct uploads and returns their verified states.
func (c *Client) CompleteUpload(ctx context.Context, repoID string, items []UploadConfirmation) ([]UploadGrant, error) {
	if c == nil {
		return nil, errors.New("invalid storage client")
	}
	return c.repository.CompleteUpload(ctx, repoID, items)
}

// Publish stores metadata, the source, assets, and the repository snapshot in
// one idempotent Catalog publication. publicationID must be reused on retry.
func (c *Client) Publish(ctx context.Context, projectID int64, publicationID string, publication Publication) (Receipt, error) {
	if c == nil {
		return Receipt{}, errors.New("invalid storage client")
	}
	body, err := archiveapi.MarshalPublication(publication)
	if err != nil {
		return Receipt{}, err
	}
	return c.catalog.Publish(ctx, projectID, publicationID, body)
}

func validateBaseURL(raw string) (string, error) {
	base := strings.TrimRight(raw, "/")
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		(u.Scheme != "https" && u.Scheme != "http") {
		return "", errors.New("invalid storage URL")
	}
	return base, nil
}
