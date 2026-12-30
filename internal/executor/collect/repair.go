package collect

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	archiveapi "github.com/goplus/rescratch/api/archive"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

// repairObjects restores references from the saved publication. Upstream may have
// changed since collection, so both the size and SHA-256 must still match.
func (w *Worker) repairObjects(ctx context.Context, key scratch.RequestKey, body []byte) (bool, error) {
	var p archiveapi.Publication
	if err := json.Unmarshal(body, &p); err != nil {
		return false, &archiveapi.Error{Kind: archiveapi.Conflict, Code: "INVALID_PUBLICATION_PLAN", Cause: err}
	}
	restore := func(archive Archive, want *archiveapi.Object, isSource bool, load func() ([]byte, error)) (bool, error) {
		got, ok, err := archive.Check(ctx, p.RepoID, "sha256", want.SHA256)
		if err != nil || ok && got == Object(*want) {
			return ok, err
		}
		source := isSource && w.collector.directMin > 0
		if source {
			release, e := w.collector.sourceBudget(ctx)
			if e != nil {
				return false, e
			}
			defer release()
		}
		data, err := load()
		if err != nil || data == nil || objectOf(data) != Object(*want) {
			return false, err
		}
		if source {
			if err := takeAssetSlot(ctx, w.collector.uploadSlots, "asset_put_wait"); err != nil {
				return false, err
			}
			defer releaseAssetSlot(w.collector.uploadSlots)
			return true, w.collector.putFile(ctx, p.RepoID, p.Source.Path, Object(*want), "", data)
		}
		return true, archive.Put(ctx, p.RepoID, Object(*want), "", data)
	}

	if p.RawMetadata != nil {
		ok, err := restore(w.archive, p.RawMetadata, false, func() ([]byte, error) {
			if p.Metadata == nil || p.Metrics == nil {
				return nil, nil
			}
			return json.Marshal(scratch.MetadataSnapshot{Metadata: *p.Metadata, Stats: *p.Metrics})
		})
		if !ok || err != nil {
			return false, err
		}
	}
	client := w.collector.Scratch
	if p.Source != nil {
		obj := archiveapi.Object{SHA256: p.Source.SHA256, Size: p.Source.Size}
		ok, err := restore(w.collector.Archive, &obj, true, func() ([]byte, error) {
			meta, _, err := client.Metadata(scratch.WithMeasure(ctx, measure), key)
			if err != nil || meta == nil {
				return nil, err
			}
			out, err := client.Project(scratch.WithMeasure(ctx, measure), key, meta)
			if !out.OK() {
				return nil, err
			}
			return out.Body, err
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
	return restore(w.collector.Archive, p.Thumbnail, false, func() ([]byte, error) {
		id := strconv.FormatInt(key.Project, 10)
		out, err := client.Get(scratch.WithMeasure(ctx, measure), key, archiveapi.EndpointThumbnail, "project:"+id,
			strings.TrimRight(client.Endpoints.Thumbnail, "/")+"/"+id+"_480x360.png", thumbnailVerdict)
		if !out.OK() {
			return nil, err
		}
		return out.Body, err
	})
}
