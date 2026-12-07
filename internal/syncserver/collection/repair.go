package collection

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"github.com/goplus/rescratch/api/archiveerr"
	"github.com/goplus/rescratch/api/catalog"
	runmodel "github.com/goplus/rescratch/internal/syncserver/run"
)

// repairObjects restores references from the saved publication. Upstream may have
// changed since collection, so both the size and SHA-256 must still match.
func (w *Worker) repairObjects(ctx context.Context, key requestKey, body []byte) (bool, error) {
	var p catalog.Publication
	if err := json.Unmarshal(body, &p); err != nil {
		return false, &archiveerr.Error{Kind: archiveerr.Conflict, Code: "INVALID_PUBLICATION_PLAN", Cause: err}
	}
	restore := func(archive Archive, want *catalog.Object, load func() ([]byte, error)) (bool, error) {
		got, ok, err := archive.Check(ctx, p.RepoID, "sha256", want.SHA256)
		if err != nil || ok && got == Object(*want) {
			return ok, err
		}
		data, err := load()
		if err != nil || data == nil || objectOf(data) != Object(*want) {
			return false, err
		}
		return true, archive.Put(ctx, p.RepoID, Object(*want), "", data)
	}

	if p.RawMetadata != nil {
		ok, err := restore(w.archive, p.RawMetadata, func() ([]byte, error) {
			if p.Metadata == nil || p.Metrics == nil {
				return nil, nil
			}
			return json.Marshal(metadataSnapshot{Metadata: *p.Metadata, Stats: *p.Metrics})
		})
		if !ok || err != nil {
			return false, err
		}
	}
	scratch := w.collector.Scratch
	if p.Source != nil {
		obj := catalog.Object{SHA256: p.Source.SHA256, Size: p.Source.Size}
		ok, err := restore(w.collector.Archive, &obj, func() ([]byte, error) {
			meta, _, err := scratch.metadata(ctx, key)
			if err != nil || meta == nil {
				return nil, err
			}
			out, err := scratch.project(ctx, key, meta)
			if out.code != "" {
				return nil, err
			}
			return out.body, err
		})
		if !ok || err != nil {
			return false, err
		}
	}
	for _, a := range p.Assets {
		if a.Object == nil {
			continue
		}
		if !assetName.MatchString(a.MD5Ext) {
			return false, nil
		}
		want := Object(*a.Object)
		got, _, err := w.collector.asset(ctx, key, p.RepoID, a.MD5Ext, &want)
		if err != nil || got != want {
			return false, err
		}
	}
	if p.Thumbnail == nil {
		return true, nil
	}
	return restore(w.collector.Archive, p.Thumbnail, func() ([]byte, error) {
		id := strconv.FormatInt(key.project, 10)
		out, err := scratch.get(ctx, key, runmodel.EndpointThumbnail, "project:"+id,
			strings.TrimRight(scratch.ThumbnailURL, "/")+"/"+id+"_480x360.png", nil)
		if out.code != "" {
			return nil, err
		}
		return out.body, err
	})
}
