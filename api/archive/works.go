package archive

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"time"
)

const WorksPath = "/internal/v1/works/"

var workVersion = regexp.MustCompile("^[a-f0-9]{64}$")

func ValidWorkVersion(s string) bool { return workVersion.MatchString(s) }

type Work struct {
	MirrorEnabled bool              `json:"mirror_enabled,omitempty"` // capability returned by Ensure
	OnDemand      bool              `json:"on_demand,omitempty"`
	Format        string            `json:"format,omitempty"`
	SourceMissing bool              `json:"source_missing,omitempty"`
	Operation     string            `json:"operation"`
	ID            int64             `json:"project_id"`
	Title         string            `json:"title"`
	Author        string            `json:"author"`
	Version       string            `json:"version"`
	Modified      *time.Time        `json:"modified_at"`
	Archived      *time.Time        `json:"archived_at"`
	Revision      int64             `json:"revision"`
	Missing       map[string]string `json:"missing_assets"`
}

func (w Work) Status() string {
	if w.Version == "" || w.SourceMissing {
		return "EMPTY"
	}
	if len(w.Missing) > 0 {
		return "PARTIAL"
	}
	if w.OnDemand {
		return "ON_DEMAND"
	}
	return "COMPLETE"
}

type SourceIntent struct {
	Format  string `json:"format,omitempty"`
	Version string `json:"version"`
	Size    int64  `json:"size"`
}
type WorkCommit struct {
	OnDemand  bool   `json:"-"` // derived by Archive, never supplied by the publisher
	Operation string `json:"operation"`
	SourceIntent
	Revision int64      `json:"revision"`
	Title    string     `json:"title"`
	Author   string     `json:"author"`
	Modified *time.Time `json:"modified_at"`
	Assets   []string   `json:"assets"`
	Upload   string     `json:"upload,omitempty"`
}
type VersionPage struct {
	Versions []WorkVersion `json:"versions"`
	Marker   string        `json:"marker,omitempty"`
}
type WorkClient struct{ RepositoryClient }

func (c WorkClient) call(ctx context.Context, id int64, method, action string, in, out any) error {
	var raw []byte
	var err error
	if in != nil {
		raw, err = json.Marshal(in)
		if err != nil {
			return err
		}
	}
	resp, err := c.ServiceRequest(ctx, method, fmt.Sprintf("%s%d%s", WorksPath, id, action), "application/json", "", raw)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return storageStatus(action, resp)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (c WorkClient) Ensure(ctx context.Context, id int64) (w Work, err error) {
	err = c.call(ctx, id, "PUT", "", nil, &w)
	return
}

func (c WorkClient) SyncAssets(ctx context.Context, id int64, names []string) error {
	var result map[string]string
	return c.call(ctx, id, "POST", "/assets", names, &result)
}

func (c WorkClient) Prepare(ctx context.Context, id int64, in SourceIntent) (g UploadGrant, err error) {
	err = c.call(ctx, id, "POST", "/source", in, &g)
	return
}

func (c WorkClient) PublishWork(ctx context.Context, id int64, in WorkCommit) (w Work, err error) {
	err = c.call(ctx, id, "POST", "/publish", in, &w)
	return
}

func (c WorkClient) Repair(ctx context.Context, id int64, version, name string) (w Work, err error) {
	err = c.call(ctx, id, "POST", "/repair", map[string]string{"version": version, "name": name}, &w)
	return
}

type WorkVersion struct {
	Format   string    `json:"format,omitempty"`
	Version  string    `json:"version"`
	Uploaded time.Time `json:"uploaded_at"`
	Size     int64     `json:"size,omitempty"` // only known during object inventory
}
type WorkFile struct {
	OnDemand bool      `json:"on_demand,omitempty"`
	Format   string    `json:"format,omitempty"`
	URL      string    `json:"url"`
	Size     int64     `json:"size"`
	Uploaded time.Time `json:"uploaded_at"`
}

func (c WorkClient) Versions(ctx context.Context, id int64, marker string) (page VersionPage, err error) {
	err = c.call(ctx, id, "GET", "/versions?marker="+url.QueryEscape(marker), nil, &page)
	return
}

func (c WorkClient) File(ctx context.Context, id int64, v string) (f WorkFile, err error) {
	err = c.call(ctx, id, "GET", "/versions/"+url.PathEscape(v), nil, &f)
	return
}

func (c WorkClient) AssetFiles(ctx context.Context, id int64, names []string) (files map[string]WorkFile, err error) {
	err = c.call(ctx, id, "POST", "/files", names, &files)
	return
}

// Image returns a short-lived URL. For avatars id is the user ID.
func (c WorkClient) Image(ctx context.Context, id int64, kind string) (f WorkFile, err error) {
	if kind != "avatar" && kind != "thumbnail" {
		return f, fmt.Errorf("invalid image kind")
	}
	err = c.call(ctx, id, "GET", "/images/"+kind, nil, &f)
	return
}
func (c WorkClient) Current(ctx context.Context, id int64) (w Work, err error) {
	err = c.call(ctx, id, "GET", "", nil, &w)
	return
}

// WorkMetadata is the allowlisted, token-free Scratch observation stored in Kodo.
type WorkMetadata struct {
	Metadata
	Stats      Metrics   `json:"stats"`
	ObservedAt time.Time `json:"observedAt"`
}

func (c WorkClient) LatestMetadata(ctx context.Context, id int64) (m WorkMetadata, err error) {
	err = (Client{Repository: c.RepositoryClient}).call(ctx, http.MethodGet, id, "/metadata", nil, &m)
	return
}
