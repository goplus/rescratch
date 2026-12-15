package web

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/web"
)

// FixtureProject 是显式离线联调输入，不是数据库种子或真实采集结果。
type FixtureProject struct {
	Project      api.ProjectResponse `json:"project"`
	VersionCount int64               `json:"versionCount"`
}

// FixtureReader 只读一份固定样例，不在正式查询失败时作为降级路径使用。
type FixtureReader struct{ projects []FixtureProject }

func LoadFixture(path string) (*FixtureReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errors.New("open fixture failed")
	}
	defer f.Close()
	var projects []FixtureProject
	decoder := json.NewDecoder(io.LimitReader(f, 8<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&projects); err != nil || projects == nil {
		return nil, errors.New("invalid project fixture")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, errors.New("fixture must contain one JSON array")
	}
	seen := make(map[int64]bool)
	for _, item := range projects {
		p := item.Project
		if p.ProjectID <= 0 || seen[p.ProjectID] || item.VersionCount < 0 ||
			(p.Status != "active" && p.Status != "gone" && p.Status != "error") {
			return nil, errors.New("fixture contains invalid or duplicate project")
		}
		seen[p.ProjectID] = true
	}
	sort.Slice(projects, func(i, j int) bool { return projects[i].Project.ProjectID < projects[j].Project.ProjectID })
	return &FixtureReader{projects: projects}, nil
}

func (s *FixtureReader) Check(ctx context.Context) error { return ctx.Err() }

func (s *FixtureReader) GetProject(ctx context.Context, id int64) (api.ProjectResponse, error) {
	if err := ctx.Err(); err != nil {
		return api.ProjectResponse{}, err
	}
	for _, item := range s.projects {
		if item.Project.ProjectID == id {
			return item.Project, nil
		}
	}
	return api.ProjectResponse{}, ErrProjectNotFound
}

func (s *FixtureReader) ListProjects(ctx context.Context, filter ProjectFilter) ([]api.ProjectListItemResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	items := make([]api.ProjectListItemResponse, 0)
	for _, item := range s.projects {
		p := item.Project
		title := ""
		if p.Title != nil {
			title = *p.Title
		}
		source := "unarchived"
		if p.CurrentVersion != nil {
			source = "partial"
			if p.CurrentVersion.Complete {
				source = "complete"
			}
		}
		after := p.ProjectID > filter.AfterID
		if filter.Sort == "observed" && filter.AfterID != 0 {
			cmp := observedOrder(p.LastObservedAt, filter.AfterObserved)
			after = cmp > 0 || (cmp == 0 && after)
		}
		if !after || (filter.Source != "" && source != filter.Source) || (filter.Status != "" && p.Status != filter.Status) ||
			(filter.AuthorID != 0 && (p.AuthorID == nil || *p.AuthorID != filter.AuthorID)) ||
			(filter.Query != "" && !strings.Contains(strings.ToLower(title), strings.ToLower(filter.Query)) && strconv.FormatInt(p.ProjectID, 10) != filter.Query) {
			continue
		}
		items = append(items, listItem(p, item.VersionCount))
		if filter.Sort != "observed" && len(items) == filter.Limit {
			break
		}
	}
	if filter.Sort == "observed" {
		sort.SliceStable(items, func(i, j int) bool { return observedOrder(items[i].LastObservedAt, items[j].LastObservedAt) < 0 })
		if len(items) > filter.Limit {
			items = items[:filter.Limit]
		}
	}
	return items, nil
}

// observedOrder 按时间降序排列，未记录时间排在最后。
func observedOrder(a, b *time.Time) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return 1
	}
	if b == nil {
		return -1
	}
	return b.Compare(*a)
}

func listItem(project api.ProjectResponse, count int64) api.ProjectListItemResponse {
	return api.ProjectListItemResponse{
		ProjectID:        project.ProjectID,
		Title:            project.Title,
		AuthorUsername:   project.AuthorUsername,
		AuthorID:         project.AuthorID,
		AuthorAvatarPath: project.AuthorAvatarPath,
		Status:           project.Status,
		ThumbnailPath:    project.ThumbnailPath,
		CurrentVersion:   project.CurrentVersion,
		VersionCount:     count,
		LastObservedAt:   project.LastObservedAt,
	}
}
