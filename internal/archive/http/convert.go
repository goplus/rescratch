package archivehttp

import (
	"encoding/json"

	api "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
)

func mapValues[A, B any](in []A, f func(A) B) []B {
	if in == nil {
		return nil
	}
	out := make([]B, len(in))
	for i, v := range in {
		out[i] = f(v)
	}
	return out
}
func mapPointer[A, B any](in *A, f func(A) B) *B {
	if in == nil {
		return nil
	}
	v := f(*in)
	return &v
}
func snapshotRequest(body api.CommitRequest) (archive.SnapshotRequest, error) {
	var parentField json.RawMessage
	switch {
	case body.Mode == archivebase.CommitModeMain && body.ParentCommitID == nil:
		parentField = body.ExpectedHead
	case body.Mode == archivebase.CommitModeDetached && body.ExpectedHead == nil:
		parentField = body.ParentCommitID
	default:
		return archive.SnapshotRequest{}, archive.ErrInvalidArgument
	}
	request := archive.SnapshotRequest{
		Mode:    body.Mode,
		Message: body.Message}
	if body.Files == nil || json.Unmarshal(parentField, &request.ParentCommitID) != nil {
		return archive.SnapshotRequest{}, archive.ErrInvalidArgument
	}
	request.Files = make([]archive.File, 0, len(body.Files))
	for _, file := range body.Files {
		if file.Size == nil {
			return archive.SnapshotRequest{}, archive.ErrInvalidArgument
		}
		request.Files = append(request.Files, archive.File{
			Path:   file.Path,
			SHA256: file.SHA256,
			Size:   *file.Size})
	}
	return request, nil
}

func publicationInput(p api.Publication) archive.ProjectPublication {
	return archive.ProjectPublication{
		ObservedAt:     p.ObservedAt,
		Result:         p.Result,
		Status:         string(p.Status),
		RepoID:         p.RepoID,
		ErrorCode:      p.ErrorCode,
		Metadata:       (*archive.Metadata)(p.Metadata),
		Metrics:        (*archive.Metrics)(p.Metrics),
		RequestSummary: (*archive.RequestSummary)(p.RequestSummary),
		Thumbnail:      (*archive.Object)(p.Thumbnail),
		RawMetadata:    (*archive.Object)(p.RawMetadata),
		Provenance: mapPointer(p.Provenance, func(v api.Provenance) archive.Provenance {
			out := archive.Provenance{
				TaskID: v.TaskID}
			if v.RunID != nil {
				out.RunID = new(v.RunID.String())
			}
			return out
		}),
		Snapshot: mapPointer(p.Snapshot, func(v api.Snapshot) archive.PublicationSnapshot {
			return archive.PublicationSnapshot{
				Kind:         v.Kind,
				ExpectedHead: v.ExpectedHead,
				CommitID:     v.CommitID,
				Files:        mapValues(v.Files, func(f api.RepositoryFile) archive.File { return archive.File(f) })}
		}),
		Source: mapPointer(p.Source, func(v api.Source) archive.Source {
			return archive.Source{
				File:   archive.File(v.RepositoryFile),
				Format: v.Format}
		}),
		Assets: mapValues(p.Assets, func(v api.Asset) archive.PublishedAsset {
			return archive.PublishedAsset{
				MD5Ext: v.MD5Ext,
				Status: v.Status,
				Object: (*archive.Object)(v.Object)}
		})}
}
func receiptDTO(r archive.PublicationReceipt) api.Receipt {
	return api.Receipt{
		PublishedAt: r.PublishedAt,
		IndexedNew:  r.IndexedNew, ObservedModifiedAt: r.ObservedModifiedAt,
		FilesComplete: r.FilesComplete,
		MissingAssets: mapValues(r.MissingAssets, func(v archive.MissingAsset) api.MissingAsset {
			return api.MissingAsset{
				MD5Ext: v.MD5Ext,
				Reason: api.MissingAssetReason(v.Reason)}
		}),
		PublicationID:    r.PublicationID,
		ProjectID:        r.ProjectID,
		ObservationID:    r.ObservationID,
		VersionID:        r.VersionID,
		RepoID:           r.RepoID,
		CommitID:         r.CommitID,
		HistoryID:        r.HistoryID,
		Status:           api.CollectionResultStatus(r.Status),
		SourceObservedAt: r.SourceObservedAt,
		SourceModifiedAt: r.SourceModifiedAt}
}
func stateDTO(s archive.State) api.State {
	return api.State{
		ProjectID:         s.ProjectID,
		Exists:            s.Exists,
		RepoID:            s.RepoID,
		Head:              s.Head,
		Status:            s.Status,
		LastObservedAt:    s.LastObservedAt,
		Thumbnail:         (*api.Object)(s.Thumbnail),
		ThumbnailModified: s.ThumbnailModified,
		RawMetadata:       (*api.Object)(s.RawMetadata),
		Current: mapPointer(s.Current, func(v archive.PublishedVersion) api.Version {
			return api.Version{
				VersionID: v.VersionID,
				CommitID:  v.CommitID,
				Modified:  v.Modified,
				Complete:  v.Complete,
				Source: api.Source{
					RepositoryFile: api.RepositoryFile(v.Source.File),
					Format:         v.Source.Format},
				Files: mapValues(v.Files, func(f archive.File) api.RepositoryFile { return api.RepositoryFile(f) }),
				Assets: mapValues(v.Assets, func(a archive.PublishedAsset) api.Asset {
					return api.Asset{
						MD5Ext: a.MD5Ext,
						Status: a.Status,
						Object: (*api.Object)(a.Object)}
				})}
		})}
}
func checkDTO(r archive.ObjectCheckResponse) api.ObjectCheckResponse {
	return api.ObjectCheckResponse{
		Available: mapValues(r.Available, func(v archive.AvailableObject) api.AvailableObject {
			return api.AvailableObject{
				ObjectQuery: api.ObjectQuery(v.ObjectQuery),
				Object:      api.Object(v.Object)}
		}),
		Missing: mapValues(r.Missing, func(v archive.ObjectQuery) api.ObjectQuery { return api.ObjectQuery(v) })}
}
