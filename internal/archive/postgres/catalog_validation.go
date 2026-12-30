package postgres

import (
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
)

var ErrPublicationNotFound = archive.ErrPublicationAbsent

func validatePublication(id int64, p *archive.ProjectPublication) error {
	if p.ObservedAt.IsZero() || p.RepoID != RepoID(id) {
		return ErrInvalidArgument
	}
	p.ObservedAt = p.ObservedAt.UTC().Truncate(1000)
	if m := p.Metadata; m != nil && (m.ID != id || m.Public == nil || !*m.Public) {
		return ErrInvalidArgument
	}
	if m := p.Metrics; m != nil {
		for _, v := range []*int64{m.Views, m.Loves, m.Favorites, m.Remixes, m.Comments} {
			if v != nil && *v < 0 {
				return ErrInvalidArgument
			}
		}
	}
	if q := p.RequestSummary; q != nil && ((q.RequestCount != nil && *q.RequestCount < 0) || (q.DurationMS != nil && *q.DurationMS < 0) || (q.ResponseBytes != nil && *q.ResponseBytes < 0)) {
		return ErrInvalidArgument
	}
	// 元数据观察与源码发布分别建模，不能把未下载源码的检查登记成完整归档。
	if p.Result == archivebase.ObservationResultMetadata {
		if p.Status != "metadata" || p.Metadata == nil || p.Metrics == nil || p.ErrorCode != "" {
			return ErrInvalidArgument
		}
		return nil
	}
	if p.Result != "gone" || p.Status != "inaccessible" || p.Metadata != nil || p.Metrics != nil {
		return ErrInvalidArgument
	}
	return nil
}
