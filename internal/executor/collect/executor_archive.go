package collect

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	api "github.com/goplus/rescratch/api/archive"
	d "github.com/goplus/rescratch/api/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	"github.com/goplus/rescratch/internal/executor/upstream"
	"github.com/goplus/rescratch/internal/source/scratch"
)

type workAPI interface {
	Ensure(context.Context, int64) (api.Work, error)
	SyncAssets(context.Context, int64, []string) error
	Prepare(context.Context, int64, api.SourceIntent) (api.UploadGrant, error)
	PublishWork(context.Context, int64, api.WorkCommit) (api.Work, error)
	Repair(context.Context, int64, string, string) (api.Work, error)
}
type WorkCollector struct {
	Archive workAPI
	Scratch upstream.Scratch
	Upload  *http.Client
}

func (x *execution) archive(ctx context.Context, p handler.ProjectArchivePayload) (d.CollectionResult, error) {
	out := d.CollectionResult{ProjectID: p.ProjectID}
	id := int64(p.ProjectID)
	var expected *time.Time
	version := string(p.VersionKey)
	if obs, ok := strings.CutPrefix(version, "obs:"); ok {
		reader, ok := x.w.catalog.(interface {
			Receipt(context.Context, int64, string) (api.Receipt, error)
		})
		if !ok {
			return out, failure("OBSERVATION_UNAVAILABLE")
		}
		r, err := reader.Receipt(ctx, id, obs)
		if err != nil {
			return out, err
		}
		if r.Status != api.CollectionResultMetadata || r.ObservationID == nil {
			return out, failure("UNVERIFIABLE_OBSERVATION")
		}
		expected = r.ObservedModifiedAt
		version = ""
	} else if !api.ValidWorkVersion(version) {
		return out, failure("INVALID_ARCHIVE_RECEIPT")
	}
	if x.w.Works == nil {
		return out, failure("ARCHIVE_UNAVAILABLE")
	}
	c := WorkCollector{x.w.Works, x.w.scratch, x.w.scratch.Client}
	release, err := x.w.sourceBudget(ctx)
	if err != nil {
		return out, err
	}
	defer release()
	w, err := c.Collect(ctx, upstream.RequestKey{Run: x.run, Project: id}, x.source.String(), version, expected)
	if err != nil {
		return out, err
	}
	a := &d.ArchiveResult{Version: d.VersionID(w.Version), OnDemand: w.OnDemand, Complete: w.Status() == "COMPLETE", Errors: map[d.AssetMD5Ext]d.RepairReason{}}
	for _, name := range slices.Sorted(maps.Keys(w.Missing)) {
		reason := d.RepairReason(w.Missing[name])
		if !reason.Valid() {
			return out, failure("INVALID_ARCHIVE_RECEIPT")
		}
		a.Missing = append(a.Missing, d.AssetMD5Ext(name))
		a.Errors[d.AssetMD5Ext(name)] = reason
	}
	out.Archive = a
	out.Receipt = new(d.ReceiptRef(fmt.Sprintf("work/%d/%d", id, w.Revision)))
	return out, nil
}

// Collect needs only Scratch and Archive HTTP clients. The dispatch adapter supplies the observation constraint.
func (c WorkCollector) Collect(ctx context.Context, key upstream.RequestKey, operation, expectedVersion string, expectedModified *time.Time) (api.Work, error) {
	id := key.Project
	w, err := c.Archive.Ensure(ctx, id)
	if err != nil {
		return w, err
	}
	if w.ID != id || operation == "" {
		return w, failure("INVALID_ARCHIVE_RECEIPT")
	}
	if !w.SourceMissing && w.Version != "" && w.Operation == operation {
		if expectedVersion != "" && expectedVersion != w.Version {
			return w, failure("VERSION_CHANGED")
		}
		if expectedModified != nil && !sameModified(expectedModified, w.Modified) {
			return w, failure("OBSERVATION_CHANGED")
		}
		return w, nil
	}
	if !w.SourceMissing && expectedVersion != "" && w.Version == expectedVersion && len(w.Missing) == 0 {
		return w, nil
	}
	ctx = upstream.WithMeasure(ctx, measure)
	meta, status, err := c.Scratch.Metadata(ctx, key)
	if err != nil {
		return w, err
	}
	if status != "" || meta == nil {
		return w, failure("SOURCE_UNAVAILABLE")
	}
	if expectedModified != nil && !sameModified(expectedModified, meta.Modified) {
		return w, failure("OBSERVATION_CHANGED")
	}
	source, err := c.Scratch.Project(ctx, key, meta)
	if err != nil {
		return w, err
	}
	if !source.OK() {
		if e := source.TransientFailure(); e != nil {
			return w, e
		}
		return w, failure("SOURCE_UNAVAILABLE")
	}
	obj := api.SourceIntent{Version: fmt.Sprintf("%x", sha256.Sum256(source.Body)), Size: int64(len(source.Body)), Format: w.Format}
	if expectedVersion != "" && obj.Version != expectedVersion {
		return w, failure("VERSION_CHANGED")
	}
	in := api.WorkCommit{Operation: operation, Revision: w.Revision, Modified: meta.Modified, SourceIntent: obj, Assets: []string{}}
	var info api.Metadata
	if json.Unmarshal(meta.Snapshot, &info) != nil {
		return w, failure("INVALID_METADATA")
	}
	if info.Title != nil {
		in.Title = *info.Title
	}
	if info.Author.Username != nil {
		in.Author = *info.Author.Username
	}
	if w.Version == obj.Version {
		if !w.SourceMissing && len(w.Missing) == 0 && w.Title == in.Title && w.Author == in.Author && (w.Modified == nil && meta.Modified == nil || sameModified(w.Modified, meta.Modified)) {
			return w, nil
		}
		for name := range w.Missing {
			in.Assets = append(in.Assets, name)
		}
	} else {
		format, names, err := scratch.InspectSource(source.Body)
		if err != nil || format == "unknown" {
			return w, failure("INVALID_PROJECT_FILE")
		}
		in.Format = format
		for _, name := range names {
			if !scratch.ValidMD5Ext(name) {
				return w, failure("INVALID_ASSET_REFERENCE")
			}
			in.Assets = append(in.Assets, name)
		}
	}
	slices.Sort(in.Assets)
	in.Assets = slices.Compact(in.Assets)
	if !w.MirrorEnabled || w.Version == in.Version && len(w.Missing) > 0 {
		for names := range slices.Chunk(in.Assets, 64) {
			if err = c.Archive.SyncAssets(ctx, id, names); err != nil {
				return w, err
			}
		}
	}
	if expectedModified != nil {
		fresh, _, err := c.Scratch.Metadata(ctx, key)
		if err != nil {
			return w, err
		}
		if fresh == nil || !sameModified(expectedModified, fresh.Modified) {
			return w, failure("OBSERVATION_CHANGED")
		}
	}
	if w.SourceMissing || w.Version != in.Version {
		g, err := c.Archive.Prepare(ctx, id, in.SourceIntent)
		if err != nil {
			return w, err
		}
		switch g.State {
		case "upload":
			if g.ID == "" || g.Key == "" || g.Token == "" {
				return w, failure("INVALID_UPLOAD_GRANT")
			}
			if err = uploadForm(ctx, c.Upload, g, source.Body); err != nil {
				return w, err
			}
			in.Upload = g.ID
		case "stored":
		default:
			return w, failure("INVALID_UPLOAD_GRANT")
		}
	}
	saved, err := c.Archive.PublishWork(ctx, id, in)
	if err == nil && (saved.ID != id || saved.Version != in.Version || saved.Operation != operation) {
		return w, failure("INVALID_ARCHIVE_RECEIPT")
	}
	return saved, err
}

func (x *execution) repair(ctx context.Context, p handler.AssetRepairPayload) (d.CollectionResult, error) {
	out := d.CollectionResult{ProjectID: p.ProjectID}
	if x.w.Works == nil {
		return out, failure("REPAIR_UNAVAILABLE")
	}
	name := string(p.AssetMD5Ext)
	w, err := x.w.Works.Repair(ctx, int64(p.ProjectID), string(p.VersionKey), name)
	if err != nil {
		return out, err
	}
	if w.ID != int64(p.ProjectID) || w.Version != string(p.VersionKey) {
		return out, failure("INVALID_REPAIR_RECEIPT")
	}
	reason, missing := w.Missing[name]
	out.Repair = &d.RepairResult{Asset: p.AssetMD5Ext, Stored: new(!missing), Verified: new(!missing), Reason: d.RepairReason(reason), References: []d.RepairReference{{ProjectID: p.ProjectID, VersionID: d.VersionID(w.Version), Resolved: !missing}}}
	if !missing {
		out.Receipt = new(d.ReceiptRef(fmt.Sprintf("work/%d/%d/%s", w.ID, w.Revision, name)))
	}
	return out, nil
}

func sameModified(a, b *time.Time) bool { return a != nil && b != nil && a.Equal(*b) }
