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
	"strconv"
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

// History identifiers must fit exactly in a browser number. Ambiguous identifiers are rejected on lookup.
func historyKey(v string) int64 {
	if !archive.ValidWorkVersion(v) {
		return 0
	}
	n, _ := strconv.ParseInt(v[:13], 16, 64)
	return n + 1
}

func (s *Reader) ListProjectVersions(ctx context.Context, id int64, f HistoryFilter) ([]HistoryItem, error) {
	var day, before *time.Time
	if f.Date != "" {
		d, err := time.Parse(time.DateOnly, f.Date)
		if err != nil {
			return nil, err
		}
		day = &d
	}
	if !f.BeforeAt.IsZero() {
		before = &f.BeforeAt
	}
	rows, err := s.db.QueryContext(ctx, `SELECT encode(version,'hex'),archived_at
 FROM archive.project_versions WHERE project_id=$1
 AND ($2::timestamptz IS NULL OR (archived_at >= $2 AND archived_at < $2 + interval '24 hours'))
 AND ($3::timestamptz IS NULL OR (archived_at,version)<($3,decode($4,'hex')))
 ORDER BY archived_at DESC,version DESC LIMIT $5`, id, day, before, f.BeforeVersion, f.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []HistoryItem
	for rows.Next() {
		var item HistoryItem
		if err := rows.Scan(&item.VersionID, &item.ObservedAt); err != nil {
			return nil, err
		}
		item.ObservedAt = item.ObservedAt.UTC()
		item.HistoryID = historyKey(item.VersionID)
		item.Reason = "source"
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *Reader) GetHistoryEvent(ctx context.Context, id, key int64) (api.ProjectHistoryDetailResponse, error) {
	out := api.ProjectHistoryDetailResponse{ProjectID: id, MissingAssets: []api.MissingAssetResponse{}}
	if key < 1 || key > 1<<52 {
		return out, ErrHistoryNotFound
	}
	v, err := s.ResolveRevision(ctx, id, Revision{Prefix: fmt.Sprintf("%013x", key-1)})
	if errors.Is(err, ErrVersionNotFound) {
		return out, ErrHistoryNotFound
	}
	if err != nil {
		return out, err
	}
	out.Event = api.VersionHistoryItemResponse{HistoryID: key, ObservedAt: v.ObservedAt, VersionID: v.VersionID, Reason: "source"}
	return out, nil
}

func (s *Reader) ResolveRevision(ctx context.Context, id int64, rev Revision) (api.ResolveRevisionResponse, error) {
	out := api.ResolveRevisionResponse{ProjectID: id}
	const fields = `SELECT encode(v.version,'hex'),v.archived_at FROM archive.project_versions v `
	var err error
	switch {
	case rev.Prefix != "":
		rows, e := s.db.QueryContext(ctx, fields+`WHERE project_id=$1 AND version BETWEEN
 decode(rpad($2,64,'0'),'hex') AND decode(rpad($2,64,'f'),'hex') LIMIT 2`, id, rev.Prefix)
		if e != nil {
			return out, e
		}
		defer rows.Close()
		for rows.Next() {
			if out.VersionID != "" {
				return out, ErrAmbiguousVersion
			}
			if err = rows.Scan(&out.VersionID, &out.ObservedAt); err != nil {
				return out, err
			}
		}
		err = rows.Err()
	case rev.At == nil && rev.Offset == 0:
		err = s.db.QueryRowContext(ctx, fields+`JOIN archive.projects USING(project_id,version) WHERE project_id=$1`, id).Scan(&out.VersionID, &out.ObservedAt)
	default:
		err = s.db.QueryRowContext(ctx, fields+`WHERE project_id=$1 AND ($2::timestamptz IS NULL OR archived_at<=$2)
 ORDER BY archived_at DESC,version DESC LIMIT 1 OFFSET $3`, id, rev.At, rev.Offset).Scan(&out.VersionID, &out.ObservedAt)
	}
	if errors.Is(err, sql.ErrNoRows) || err == nil && out.VersionID == "" {
		return out, ErrVersionNotFound
	}
	if err != nil {
		return out, err
	}
	out.HistoryID = historyKey(out.VersionID)
	out.ObservedAt = out.ObservedAt.UTC()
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
 SELECT a.*, a.author AS author_username, coalesce(a.author_id,c.author_user_id) AS author_user_id, coalesce(c.status,'active') AS status,
 coalesce(c.last_observed_at,a.archived_at) AS last_observed_at,c.first_seen_at
 FROM archive.projects a LEFT JOIN mirror.projects c USING(project_id)
 WHERE a.version IS NOT NULL OR c.project_id IS NOT NULL
) p
LEFT JOIN archive.project_versions first_version ON first_version.project_id=p.project_id AND first_version.version=p.version
LEFT JOIN mirror.users author ON author.user_id=p.author_user_id AND p.status='active'
LEFT JOIN LATERAL (
 SELECT encode(p.version,'hex') AS version_id,p.format AS format,
 p.source_size AS byte_size,coalesce(first_version.archived_at,p.archived_at) AS first_seen_at,p.asset_count,
 (SELECT count(*) FROM jsonb_object_keys(p.missing_assets)) AS missing_asset_count,
 p.missing_assets='{}' AND NOT p.on_demand AS complete WHERE p.version IS NOT NULL
) v ON true
LEFT JOIN LATERAL (SELECT p.modified_at AS upstream_modified_at) modified ON true
`

func (s *Reader) projection(detail bool) string {
	fields := `'versionCount',p.version_count`
	if detail {
		fields = `'firstSeenAt',p.first_seen_at,
 'description',CASE WHEN p.status='active' THEN p.description END,
 'instructions',CASE WHEN p.status='active' THEN p.instructions END,
 'createdAt',CASE WHEN p.status='active' THEN p.created_at END,
 'sharedAt',CASE WHEN p.status='active' THEN p.shared_at END,
 'remixParentId',CASE WHEN p.status='active' THEN p.remix_parent_id END,
 'remixRootId',CASE WHEN p.status='active' THEN p.remix_root_id END,
 'metrics',CASE WHEN p.status='active' THEN (
 SELECT jsonb_build_object('observedAt',observed_at,'views',metrics->'views','loves',metrics->'loves',
 'favorites',metrics->'favorites','comments',metrics->'comments','remixes',metrics->'remixes')
 FROM mirror.observations WHERE project_id=p.project_id AND result='metadata'
 ORDER BY observed_at DESC,observation_id DESC LIMIT 1) END`
	}
	if s.MirrorImages {
		fields += `, 'thumbnailPath', CASE WHEN p.status='active' THEN '/api/v1/projects/'||p.project_id||'/thumbnail' END`
	}
	return `SELECT jsonb_strip_nulls(jsonb_build_object(
 'projectId',p.project_id,'status',p.status,'title',p.title,'authorUsername',p.author_username,
 'authorId',CASE WHEN p.status='active' THEN coalesce(p.author_id,author.user_id) END, 'authorAvatarPath', ` + s.avatarPath("author") + `,
 'lastObservedAt',p.last_observed_at,
` + currentVersionProjection + fields + "))" + workJoins
}

func (s *Reader) GetProject(ctx context.Context, id int64) (api.ProjectResponse, error) {
	return s.project(ctx, id, s.projection(true))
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
