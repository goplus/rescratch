package query

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	archive "github.com/goplus/rescratch/api/archive"
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/source/scratch"
	pack "github.com/goplus/rescratch/internal/web/export"
)

var workHTTP = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func OpenWorkFile(ctx context.Context, location string, size int64) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", location, nil)
	if err != nil || req.URL.Scheme != "https" || req.URL.User != nil || size < 0 {
		return nil, ErrStorageUnavailable
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := workHTTP.Do(req)
	if err != nil {
		return nil, ErrStorageUnavailable
	}
	if resp.StatusCode != 200 || resp.ContentLength >= 0 && resp.ContentLength != size {
		resp.Body.Close()
		return nil, ErrStorageUnavailable
	}
	return resp.Body, nil
}

func (s *Reader) versions(ctx context.Context, id int64) ([]archive.WorkVersion, error) {
	// Every committed publication advances revision, including a switch back to an older digest.
	var revision int64
	if s.db != nil {
		err := s.db.QueryRowContext(ctx, "SELECT revision FROM archive.projects WHERE project_id=$1", id).Scan(&revision)
		if errors.Is(err, sql.ErrNoRows) {
			return s.listVersions(ctx, id)
		}
		if err != nil {
			return nil, err
		}
	}
	key := fmt.Sprintf("%d/%d", id, revision)
	return s.historyIndex.load(ctx, key, 100000, time.Minute, func() ([]archive.WorkVersion, int, error) {
		versions, err := s.listVersions(ctx, id)
		return versions, len(versions), err
	})
}

func (s *Reader) listVersions(ctx context.Context, id int64) ([]archive.WorkVersion, error) {
	var versions []archive.WorkVersion
	marker := ""
	for {
		page, err := s.Client.Versions(ctx, id, marker)
		if err != nil {
			return nil, err
		}
		versions = append(versions, page.Versions...)
		if page.Marker == "" {
			break
		}
		if page.Marker == marker {
			return nil, ErrStorageUnavailable
		}
		marker = page.Marker
	}
	sort.Slice(versions, func(i, j int) bool {
		a, b := versions[i], versions[j]
		if a.Uploaded.Equal(b.Uploaded) {
			return historyKey(a.Version) > historyKey(b.Version)
		}
		return a.Uploaded.After(b.Uploaded)
	})
	return versions, nil
}

// History identifiers must fit exactly in a browser number. Ambiguous identifiers are rejected on lookup.
func historyKey(v string) int64 {
	if !archive.ValidWorkVersion(v) {
		return 0
	}
	n, _ := strconv.ParseInt(v[:13], 16, 64)
	return n + 1
}

func (s *Reader) ListProjectVersions(ctx context.Context, id int64, f HistoryFilter) ([]HistoryItem, error) {
	versions, err := s.versions(ctx, id)
	if err != nil {
		return nil, err
	}
	var out []HistoryItem
	for _, v := range versions {
		at := v.Uploaded.UTC()
		key := historyKey(v.Version)
		if f.Date != "" && at.Format("2006-01-02") != f.Date {
			continue
		}
		if !f.BeforeAt.IsZero() && (at.After(f.BeforeAt) || at.Equal(f.BeforeAt) && key >= f.BeforeObservationID) {
			continue
		}
		out = append(out, HistoryItem{ObservationID: key, VersionHistoryItemResponse: api.VersionHistoryItemResponse{HistoryID: key, ObservedAt: at, VersionID: v.Version, Reason: "source"}})
		if len(out) == f.Limit {
			break
		}
	}
	return out, nil
}

func (s *Reader) GetHistoryEvent(ctx context.Context, id, key int64) (api.ProjectHistoryDetailResponse, error) {
	out := api.ProjectHistoryDetailResponse{ProjectID: id, MissingAssets: []api.MissingAssetResponse{}}
	versions, err := s.versions(ctx, id)
	if err != nil {
		return out, err
	}
	for _, v := range versions {
		if historyKey(v.Version) != key {
			continue
		}
		if out.Event.VersionID != "" {
			return out, ErrAmbiguousVersion
		}
		out.Event = api.VersionHistoryItemResponse{HistoryID: key, ObservedAt: v.Uploaded, VersionID: v.Version, Reason: "source"}
	}
	if out.Event.VersionID == "" {
		return out, ErrHistoryNotFound
	}
	return out, nil
}

func (s *Reader) ResolveRevision(ctx context.Context, id int64, rev Revision) (api.ResolveRevisionResponse, error) {
	out := api.ResolveRevisionResponse{ProjectID: id}
	if rev.Prefix == "" && rev.At == nil && rev.Offset == 0 {
		row, err := s.Client.Current(ctx, id)
		if err != nil {
			return out, err
		}
		if row.Version == "" || row.SourceMissing {
			return out, ErrVersionNotFound
		}
		rev.Prefix = row.Version
	}
	versions, err := s.versions(ctx, id)
	if err != nil {
		return out, err
	}
	for _, v := range versions {
		if !strings.HasPrefix(v.Version, rev.Prefix) || rev.At != nil && v.Uploaded.After(*rev.At) {
			continue
		}
		if rev.Offset > 0 {
			rev.Offset--
			continue
		}
		if out.VersionID != "" {
			return out, ErrAmbiguousVersion
		}
		out.VersionID = v.Version
		out.HistoryID = historyKey(v.Version)
		out.ObservedAt = v.Uploaded
		if rev.Prefix == "" {
			break
		}
	}
	if out.VersionID == "" {
		return out, ErrVersionNotFound
	}
	return out, nil
}

func (s *Reader) source(ctx context.Context, id int64, prefix string, h int64) (string, archive.WorkFile, error) {
	if !archive.ValidWorkVersion(prefix) {
		v, err := s.ResolveRevision(ctx, id, Revision{Prefix: prefix})
		if err != nil {
			return "", archive.WorkFile{}, err
		}
		prefix = v.VersionID
	}
	if h != 0 && historyKey(prefix) != h {
		return "", archive.WorkFile{}, ErrHistoryNotFound
	}
	f, err := s.Client.File(ctx, id, prefix)
	var remote interface{ HTTPStatus() int }
	if errors.As(err, &remote) && remote.HTTPStatus() == 404 {
		return "", f, ErrVersionNotFound
	}
	if err != nil || !scratch.SupportsExportFormat(f.Format) || f.Format == "unknown" || f.Size <= 0 || f.Size > 64<<20 || f.URL == "" {
		return "", f, ErrStorageUnavailable
	}
	return prefix, f, nil
}

func (s *Reader) GetVersionSource(ctx context.Context, id int64, prefix string, h int64) (SourceReference, error) {
	v, f, err := s.source(ctx, id, prefix, h)
	if err != nil {
		return SourceReference{}, err
	}
	return SourceReference{VersionID: v, Format: f.Format, ByteSize: f.Size, File: &FileReference{DownloadURL: f.URL, Path: scratch.SourcePath(f.Format), SHA256: v, ByteSize: f.Size, VerificationStatus: "verified"}}, nil
}

func (s *Reader) inventory(ctx context.Context, id int64, prefix string, h int64) (*versionSnapshot, map[string]archive.WorkFile, error) {
	v, f, err := s.source(ctx, id, prefix, h)
	if err != nil {
		return nil, nil, err
	}
	names, err := sourceReferences(ctx, v, f)
	if err != nil {
		return nil, nil, err
	}
	path := scratch.SourcePath(f.Format)
	snap := &versionSnapshot{Version: v, Format: f.Format, Observed: f.Uploaded, Size: f.Size, Files: map[string]archive.RepositoryFile{path: {Path: path, SHA256: v, Size: f.Size}}}
	files := map[string]archive.WorkFile{path: f}
	for group := range slices.Chunk(names, 64) {
		stored, err := s.Client.AssetFiles(ctx, id, group)
		if err != nil {
			return nil, nil, err
		}
		for _, name := range group {
			item, ok := stored[name]
			if !ok {
				snap.Missing = append(snap.Missing, api.MissingAssetResponse{MD5Ext: name, Reason: "missing"})
				continue
			}
			if item.OnDemand {
				if snap.Pending == nil {
					snap.Pending = map[string]bool{}
				}
				snap.Pending[name] = true
			}
			files[name] = item
			snap.Files[name] = archive.RepositoryFile{Path: name, Size: item.Size}
		}
	}
	return snap, files, nil
}

func sourceReferences(ctx context.Context, v string, f archive.WorkFile) ([]string, error) {
	body, err := OpenWorkFile(ctx, f.URL, f.Size)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	raw, err := io.ReadAll(io.LimitReader(body, f.Size+1))
	if err != nil || int64(len(raw)) != f.Size || fmt.Sprintf("%x", sha256.Sum256(raw)) != v {
		return nil, ErrStorageUnavailable
	}
	format, names, err := scratch.InspectSource(raw)
	if err != nil || format != f.Format {
		return nil, ErrStorageUnavailable
	}
	return names, nil
}

func (s *Reader) GetVersionAsset(ctx context.Context, id int64, prefix, name string, h int64) (FileReference, error) {
	v, source, err := s.source(ctx, id, prefix, h)
	if err != nil {
		return FileReference{}, err
	}
	key := fmt.Sprintf("%s/%s/%d", v, source.Format, source.Size)
	names, err := s.assetIndex.load(ctx, key, 200000, 10*time.Minute, func() ([]string, int, error) {
		names, err := sourceReferences(ctx, v, source)
		if err != nil {
			return nil, 0, err
		}
		// Only valid filenames can enter the cache. Bound retained memory per name.
		for _, n := range names {
			if !scratch.ValidMD5Ext(n) {
				return nil, 0, ErrStorageUnavailable
			}
		}
		return slices.Clone(names), len(names), nil
	})
	if err != nil {
		return FileReference{}, err
	}
	if _, ok := slices.BinarySearch(names, name); !ok {
		return FileReference{}, ErrAssetNotFound
	}
	files, err := s.Client.AssetFiles(ctx, id, []string{name})
	if err != nil {
		return FileReference{}, err
	}
	f, ok := files[name]
	if !ok {
		return FileReference{}, ErrArchivedObjectLost
	}
	if f.OnDemand {
		data, err := ReadMirrorAsset(ctx, f.URL, name)
		if err != nil {
			return FileReference{}, err
		}
		return FileReference{Data: data, Path: name, ByteSize: int64(len(data)), VerificationStatus: "verified"}, nil
	}
	return FileReference{DownloadURL: f.URL, Path: name, ByteSize: f.Size, VerificationStatus: "verified"}, nil
}

func (s *Reader) GetVersion(ctx context.Context, id int64, prefix string, h int64) (api.ProjectVersionDetailResponse, error) {
	snap, _, err := s.inventory(ctx, id, prefix, h)
	if err != nil {
		return api.ProjectVersionDetailResponse{}, err
	}
	return snap.detail(id, h), nil
}

func (s *Reader) GetExportPlan(ctx context.Context, id int64, prefix string, h int64) (pack.Plan, error) {
	snap, files, err := s.inventory(ctx, id, prefix, h)
	if err != nil {
		return pack.Plan{}, err
	}
	plan := snap.export(id)
	for i, f := range plan.Files {
		plan.Files[i].DownloadURL = files[f.Path].URL
		plan.Files[i].OnDemand = files[f.Path].OnDemand
	}
	return plan, nil
}

func (s *Reader) CheckHistory(ctx context.Context) error { return s.Check(ctx) }

func (s *Reader) CheckExport(ctx context.Context) error { return s.Check(ctx) }

// Drive the list from archive.projects so source-only publications are visible.
// The catalog supplies visibility and author identity during the transition.
const workJoins = `
FROM (
 SELECT a.*, a.author AS author_username, c.author_user_id, coalesce(c.status,'active') AS status,
 coalesce(c.last_observed_at,a.archived_at) AS last_observed_at,c.first_seen_at
 FROM archive.projects a LEFT JOIN mirror.projects c USING(project_id)
 WHERE a.version IS NOT NULL OR c.project_id IS NOT NULL
) p
LEFT JOIN mirror.users author ON author.user_id=p.author_user_id AND p.status='active'
LEFT JOIN LATERAL (
 SELECT encode(p.version,'hex') AS version_id,p.format AS format,
 p.source_size AS byte_size,p.archived_at AS first_seen_at,p.asset_count,
 (SELECT count(*) FROM jsonb_object_keys(p.missing_assets)) AS missing_asset_count,
 p.missing_assets='{}' AND NOT p.on_demand AS complete WHERE p.version IS NOT NULL
) v ON true
LEFT JOIN LATERAL (SELECT p.modified_at AS upstream_modified_at) modified ON true
`

func (s *Reader) projection(detail bool) string {
	fields := `'versionCount',p.version_count`
	if detail {
		fields = `'firstSeenAt',p.first_seen_at`
	}
	if s.MirrorImages {
		fields += `, 'thumbnailPath', CASE WHEN p.status='active' THEN '/api/v1/projects/'||p.project_id||'/thumbnail' END`
	}
	return `SELECT jsonb_strip_nulls(jsonb_build_object(
 'projectId',p.project_id,'status',p.status,'title',p.title,'authorUsername',p.author_username,
 'authorId',author.user_id, 'authorAvatarPath', ` + s.avatarPath("author") + `,
 'lastObservedAt',p.last_observed_at,
` + currentVersionProjection + fields + "))" + workJoins
}

func (s *Reader) GetProject(ctx context.Context, id int64) (api.ProjectResponse, error) {
	out, err := s.project(ctx, id, s.projection(true))
	if err != nil || out.Status != "active" {
		return out, err
	}
	m, err := s.Client.LatestMetadata(ctx, id)
	var remote *archive.ResponseError
	if errors.As(err, &remote) && remote.Status == 404 && remote.Code == "OBJECT_NOT_FOUND" {
		return out, nil
	}
	if err != nil || m.ID != id || m.Public == nil || !*m.Public {
		return out, ErrStorageUnavailable
	}
	out.Title, out.Description, out.Instructions = m.Title, m.Description, m.Instructions
	out.AuthorID, out.AuthorUsername = m.Author.ID, m.Author.Username
	out.CreatedAt, out.SharedAt = m.History.Created, m.History.Shared
	if m.Remix != nil {
		out.RemixParentID, out.RemixRootID = m.Remix.Parent, m.Remix.Root
	}
	out.Metrics = &api.ProjectMetricsResponse{ObservedAt: m.ObservedAt, Views: m.Stats.Views, Loves: m.Stats.Loves, Favorites: m.Stats.Favorites, Remixes: m.Stats.Remixes, Comments: m.Stats.Comments}
	return out, nil
}

func (s *Reader) ListProjects(ctx context.Context, f ProjectFilter) ([]api.ProjectListItemResponse, error) {
	return s.projects(ctx, f, s.projection(false))
}

func (s *Reader) Check(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, s.projection(true)+" WHERE false")
	if err != nil {
		return err
	}
	return rows.Close()
}
