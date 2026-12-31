package archivehttp

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/source/scratch"
)

type WorkStore interface {
	Versions(context.Context, int64, string) (api.VersionPage, error)
	Version(context.Context, int64, string) (api.WorkVersion, error)
	Repaired(context.Context, int64, string, string) (api.Work, error)
	Get(context.Context, int64) (api.Work, error)
	Ensure(context.Context, int64) (api.Work, error)
	Batch(context.Context, []int64) ([]api.Work, error)
	Save(context.Context, int64, api.WorkCommit, map[string]string) (api.Work, error)
}
type WorkObjects interface {
	References(context.Context, api.Work, string) (bool, error)
	Sources(context.Context, []api.Work) (map[int64]bool, error)
	Asset(context.Context, string, bool) error
	PrepareSource(context.Context, int64, api.SourceIntent) (api.UploadGrant, error)
	StoreSource(context.Context, int64, api.WorkCommit) error
	Download(context.Context, int64, api.WorkVersion) (api.WorkFile, error)
	AssetFiles(context.Context, []string) (map[string]api.WorkFile, error)
}
type mirrorStorage interface {
	MirrorEnabled() bool
	ImageURL(kind string, id int64) (string, error)
}

func mirrors(o WorkObjects) bool { m, ok := o.(mirrorStorage); return ok && m.MirrorEnabled() }

type workHandler struct {
	db      WorkStore
	objects WorkObjects
	slots   chan struct{}
}

func NewWorks(db WorkStore, objects WorkObjects, publisher, reader string) (http.Handler, error) {
	if err := validateToken("auth.publisher_token_env", publisher); err != nil {
		return nil, err
	}
	if err := validateToken("auth.reader_token_env", reader); err != nil {
		return nil, err
	}
	if publisher == reader {
		return nil, errors.New("tokens must differ")
	}
	access := NewAccess(map[string]string{"sync": publisher, "reader": reader})
	h := workHandler{db, objects, make(chan struct{}, 64)}
	mux := http.NewServeMux()
	const base = api.WorksPath + "{id}"
	for _, route := range []string{
		"PUT " + base, "GET " + base, "GET " + base + "/images/{kind}",
		"POST " + base + "/assets", "POST " + base + "/files",
		"POST " + base + "/source", "POST " + base + "/publish", "POST " + base + "/repair",
		"GET " + base + "/versions", "GET " + base + "/versions/{version}",
		"GET " + base + "/versions/{version}/assets/{name}", "POST " + api.CurrentVersionsPath,
	} {
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			caller := access.Authenticate(w, r)
			if caller == "" {
				return
			}
			if caller == "reader" && r.Method != "GET" && r.Pattern != "POST "+base+"/files" && r.URL.Path != api.CurrentVersionsPath {
				w.WriteHeader(403)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 28*time.Second)
			defer cancel()
			result, err := h.handle(w, r.WithContext(ctx))
			switch {
			case errors.Is(err, archive.ErrInvalidArgument), errors.Is(err, archive.ErrHashMismatch):
				Error(w, 400, "INVALID_ARGUMENT", "invalid work request", nil)
			case errors.Is(err, sql.ErrNoRows), errors.Is(err, fs.ErrNotExist):
				w.WriteHeader(404)
			case errors.Is(err, errStaleWork):
				Error(w, 409, "REF_CONFLICT", "stale version", nil)
			case err != nil:
				w.WriteHeader(503)
			default:
				WriteJSON(w, 200, result)
			}
		})
	}
	return mux, nil
}

var errStaleWork = errors.New("stale work revision")

func validIntent(in api.SourceIntent) bool {
	return scratch.SupportsExportFormat(in.Format) && in.Format != "unknown" && api.ValidWorkVersion(in.Version) && in.Size > 0 && in.Size <= 64<<20
}

func (h workHandler) handle(w http.ResponseWriter, r *http.Request) (any, error) {
	ctx := r.Context()
	if r.URL.Path == api.CurrentVersionsPath {
		var ids []int64
		if !ReadJSON(w, r, &ids) || len(ids) == 0 || len(ids) > 64 {
			return nil, archive.ErrInvalidArgument
		}
		seen := map[int64]bool{}
		for _, id := range ids {
			if seen[id] {
				return nil, archive.ErrInvalidArgument
			}
			seen[id] = true
			if id < 1 {
				return nil, archive.ErrInvalidArgument
			}
		}
		rows, err := h.db.Batch(ctx, ids)
		if err != nil {
			return rows, err
		}
		present, err := h.objects.Sources(ctx, rows)
		if err != nil {
			return nil, err
		}
		byID := map[int64]api.Work{}
		for _, row := range rows {
			byID[row.ID] = row
		}
		states := make([]api.State, len(ids))
		for i, id := range ids {
			row, ok := byID[id]
			states[i] = api.State{ProjectID: id, RepoID: archive.ProjectRepoID(id), Exists: ok}
			if row.Version == "" || !present[id] {
				continue
			}
			v := &api.Version{VersionID: row.Version, Modified: row.Modified, OnDemand: row.OnDemand, Complete: row.Status() == "COMPLETE"}
			v.Source.SHA256 = row.Version
			v.Source.Format = archivebase.ProjectFormat(row.Format)
			v.Source.Path = scratch.SourcePath(row.Format)
			for name, reason := range row.Missing {
				v.Assets = append(v.Assets, api.Asset{MD5Ext: name, Status: archivebase.VersionAssetStatus(reason)})
			}
			states[i].Current = v
		}
		return states, nil
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id < 1 || strconv.FormatInt(id, 10) != r.PathValue("id") {
		return nil, archive.ErrInvalidArgument
	}
	const base = api.WorksPath + "{id}"
	switch r.Pattern {
	case "PUT " + base, "GET " + base:
		var row api.Work
		if r.Method == http.MethodPut {
			row, err = h.db.Ensure(ctx, id)
		} else {
			row, err = h.db.Get(ctx, id)
		}
		row.MirrorEnabled = mirrors(h.objects)
		if err != nil || row.Version == "" {
			return row, err
		}
		present, err := h.objects.Sources(ctx, []api.Work{row})
		row.SourceMissing = !present[id]
		return row, err
	case "GET " + base + "/images/{kind}":
		m, ok := h.objects.(mirrorStorage)
		if !ok || !m.MirrorEnabled() {
			return nil, fs.ErrNotExist
		}
		location, err := m.ImageURL(r.PathValue("kind"), id)
		return api.WorkFile{URL: location, OnDemand: true}, err
	case "GET " + base + "/versions":
		marker := r.URL.Query().Get("marker")
		if marker != "" && !api.ValidWorkVersion(marker) {
			return nil, archive.ErrInvalidArgument
		}
		return h.db.Versions(ctx, id, marker)
	case "GET " + base + "/versions/{version}":
		v := r.PathValue("version")
		if !api.ValidWorkVersion(v) {
			return nil, archive.ErrInvalidArgument
		}
		indexed, err := h.db.Version(ctx, id, v)
		if err != nil {
			return nil, err
		}
		return h.objects.Download(ctx, id, indexed)
	case "POST " + base + "/files":
		var names []string
		if !ReadJSON(w, r, &names) || len(names) == 0 || len(names) > 64 {
			return nil, archive.ErrInvalidArgument
		}
		for _, name := range names {
			if !scratch.ValidMD5Ext(name) {
				return nil, archive.ErrInvalidArgument
			}
		}
		return h.objects.AssetFiles(ctx, names)
	case "POST " + base + "/source":
		var in api.SourceIntent
		if !ReadJSON(w, r, &in) || !validIntent(in) {
			return nil, archive.ErrInvalidArgument
		}
		return h.objects.PrepareSource(ctx, id, in)
	case "POST " + base + "/assets":
		var names []string
		if !ReadJSON(w, r, &names) || len(names) == 0 || len(names) > 64 {
			return nil, archive.ErrInvalidArgument
		}
		if mirrors(h.objects) {
			cur, err := h.db.Get(ctx, id)
			if err != nil {
				return nil, err
			}
			for _, name := range names {
				if !scratch.ValidMD5Ext(name) {
					return nil, archive.ErrInvalidArgument
				}
			}
			names = slices.DeleteFunc(names, func(n string) bool { _, ok := cur.Missing[n]; return !ok })
		}
		return h.assets(ctx, names, true)
	case "GET " + base + "/versions/{version}/assets/{name}":
		v, name := r.PathValue("version"), r.PathValue("name")
		if !api.ValidWorkVersion(v) || !scratch.ValidMD5Ext(name) {
			return nil, archive.ErrInvalidArgument
		}
		cur, err := h.db.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		if cur.Version != v {
			return false, nil
		}
		if _, missing := cur.Missing[name]; missing {
			return false, nil
		}
		return h.hasAsset(ctx, cur, name)
	case "POST " + base + "/repair":
		var q struct{ Version, Name string }
		if !ReadJSON(w, r, &q) || !api.ValidWorkVersion(q.Version) || !scratch.ValidMD5Ext(q.Name) {
			return nil, archive.ErrInvalidArgument
		}
		cur, err := h.db.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		if cur.Version != q.Version {
			return nil, errStaleWork
		}
		if _, ok := cur.Missing[q.Name]; !ok {
			// A repeated repair must still belong to this version.
			valid, err := h.hasAsset(ctx, cur, q.Name)
			if err != nil {
				return nil, err
			}
			if !valid {
				return nil, errStaleWork
			}
			return cur, nil
		}
		missing, err := h.assets(ctx, []string{q.Name}, true)
		if err != nil || len(missing) > 0 {
			return cur, err
		}
		updated, err := h.db.Repaired(ctx, id, q.Version, q.Name)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errStaleWork
		}
		return updated, err
	case "POST " + base + "/publish":
		var in api.WorkCommit
		if !ReadJSON(w, r, &in) || !validIntent(in.SourceIntent) || in.Operation == "" || len(in.Operation) > 128 || in.Revision < 0 || in.Assets == nil || len(in.Assets) > 100000 {
			return nil, archive.ErrInvalidArgument
		}
		if in.Upload != "" {
			u, err := uuid.Parse(in.Upload)
			if err != nil || u.String() != in.Upload {
				return nil, archive.ErrInvalidArgument
			}
		}
		return h.publish(ctx, id, in)
	}
	return nil, archive.ErrInvalidArgument
}

func (h workHandler) publish(ctx context.Context, id int64, in api.WorkCommit) (api.Work, error) {
	cur, err := h.db.Get(ctx, id)
	if err != nil {
		return cur, err
	}
	if cur.Version == in.Version && cur.Format != in.Format {
		return cur, archive.ErrInvalidArgument
	}
	if cur.Revision != in.Revision || cur.Operation == in.Operation && (in.Upload == "" || in.Version != cur.Version) {
		if cur.Operation == in.Operation && cur.Revision == in.Revision+1 && cur.Version == in.Version && cur.Title == in.Title && cur.Author == in.Author && sameTime(cur.Modified, in.Modified) {
			return cur, nil
		}
		return cur, errStaleWork
	}
	if cur.Modified != nil && (in.Modified == nil || in.Modified.Before(*cur.Modified)) {
		return cur, errStaleWork
	}
	slices.Sort(in.Assets)
	in.Assets = slices.Compact(in.Assets)
	names := in.Assets
	if cur.Version == in.Version {
		in.Assets = nil
		names = nil
		for name := range cur.Missing {
			names = append(names, name)
		}
	}
	in.OnDemand = mirrors(h.objects) && cur.Version != in.Version && len(names) > 0
	if in.OnDemand {
		for _, name := range names {
			if !scratch.ValidMD5Ext(name) {
				return cur, archive.ErrInvalidArgument
			}
		}
		names = nil
	}
	missing, err := h.assets(ctx, names, false)
	if err != nil {
		return cur, err
	}
	if err = h.objects.StoreSource(ctx, id, in); err != nil {
		return cur, err
	}
	// StoreSource verifies the exact source key. History enumeration is asynchronous.
	saved, err := h.db.Save(ctx, id, in, missing)
	if errors.Is(err, sql.ErrNoRows) {
		return cur, errStaleWork
	}
	return saved, err
}

func sameTime(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.UnixMicro() == b.UnixMicro()
}

func (h workHandler) assets(ctx context.Context, names []string, fetch bool) (map[string]string, error) {
	unique := make(map[string]struct{}, len(names))
	for _, n := range names {
		if !scratch.ValidMD5Ext(n) {
			return nil, archive.ErrInvalidArgument
		}
		unique[n] = struct{}{}
	}
	missing := make(map[string]string)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for name := range unique {
		select {
		case h.slots <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return nil, ctx.Err()
		}
		wg.Go(func() {
			defer func() { <-h.slots }()
			err := h.objects.Asset(ctx, name, fetch)
			if err != nil {
				reason := "server_error"
				if errors.Is(err, archive.ErrHashMismatch) {
					reason = "bad_hash"
				} else if errors.Is(err, fs.ErrNotExist) {
					reason = "missing"
				}
				mu.Lock()
				missing[name] = reason
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return missing, ctx.Err()
}

func (h workHandler) hasAsset(ctx context.Context, row api.Work, name string) (bool, error) {
	valid, err := h.objects.References(ctx, row, name)
	if err != nil || !valid {
		return false, err
	}
	err = h.objects.Asset(ctx, name, false)
	return err == nil, err
}
