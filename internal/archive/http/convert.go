package archivehttp

import (
	api "github.com/goplus/rescratch/api/archive"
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

		Provenance: mapPointer(p.Provenance, func(v api.Provenance) archive.Provenance {
			out := archive.Provenance{
				TaskID: v.TaskID}
			if v.RunID != nil {
				out.RunID = new(v.RunID.String())
			}
			return out
		}),
	}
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
	return api.State{ProjectID: s.ProjectID, Exists: s.Exists, RepoID: s.RepoID, Status: s.Status, LastObservedAt: s.LastObservedAt}
}
