package catalog

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/source/scratch"
)

var assetPathPattern = regexp.MustCompile(`^[a-f0-9]{32}[.][a-z0-9]{1,16}$`)
var ErrPublicationMismatch = archive.ErrPublicationMismatch
var ErrPublicationNotFound = archive.ErrPublicationAbsent

func validatePublication(id int64, p *archiveapi.Publication) error {
	if p.ObservedAt.IsZero() || p.RepoID != RepoID(id) {
		return storage.ErrInvalidArgument
	}
	p.ObservedAt = p.ObservedAt.UTC().Truncate(1000)
	if m := p.Metadata; m != nil && (m.ID != id || m.Public == nil || !*m.Public) {
		return storage.ErrInvalidArgument
	}
	if m := p.Metrics; m != nil {
		for _, v := range []*int64{m.Views, m.Loves, m.Favorites, m.Remixes, m.Comments} {
			if v != nil && *v < 0 {
				return storage.ErrInvalidArgument
			}
		}
	}
	if q := p.RequestSummary; q != nil && ((q.RequestCount != nil && *q.RequestCount < 0) || (q.DurationMS != nil && *q.DurationMS < 0) || (q.ResponseBytes != nil && *q.ResponseBytes < 0)) {
		return storage.ErrInvalidArgument
	}
	if p.Result != "ok" {
		if (p.Status != "failed" || p.Result != "error") && (p.Status != "inaccessible" || p.Result != "gone") {
			return storage.ErrInvalidArgument
		}
		if p.Source != nil || p.Snapshot != nil || len(p.Assets) > 0 || (p.Metadata == nil && (p.Thumbnail != nil || p.RawMetadata != nil)) {
			return storage.ErrInvalidArgument
		}
		return nil
	}
	if p.Source == nil || p.Metadata == nil || p.Snapshot == nil {
		return storage.ErrInvalidArgument
	}
	switch p.Source.Format {
	case archivebase.ProjectFormatScratch3JSON, archivebase.ProjectFormatScratch2JSON, archivebase.ProjectFormatSB2Zip, archivebase.ProjectFormatScratch1, archivebase.ProjectFormatUnknown:
	default:
		return storage.ErrInvalidArgument
	}
	if scratch.SourcePath(string(p.Source.Format)) != p.Source.Path {
		return storage.ErrInvalidArgument
	}
	if p.Snapshot.Kind == archivebase.SnapshotKindReuse {
		if !archive.ValidIdentifier(p.Snapshot.CommitID) || p.Snapshot.ExpectedHead != nil || len(p.Snapshot.Files) > 0 {
			return storage.ErrInvalidArgument
		}
	} else if p.Snapshot.Kind == archivebase.SnapshotKindReplace {
		if p.Snapshot.CommitID != "" {
			return storage.ErrInvalidArgument
		}
		slices.SortFunc(p.Snapshot.Files, func(a, b archiveapi.RepositoryFile) int { return cmp.Compare(a.Path, b.Path) })
		if err := storage.ValidateManifest(p.Snapshot.Files); err != nil {
			return err
		}
	} else {
		return storage.ErrInvalidArgument
	}
	slices.SortFunc(p.Assets, func(a, b archiveapi.Asset) int { return cmp.Compare(a.MD5Ext, b.MD5Ext) })
	missing := 0
	for i, a := range p.Assets {
		if !assetPathPattern.MatchString(a.MD5Ext) || (i > 0 && p.Assets[i-1].MD5Ext == a.MD5Ext) {
			return storage.ErrInvalidArgument
		}
		switch a.Status {
		case "ok":
			if a.Object == nil {
				return storage.ErrInvalidArgument
			}
		case "missing", "bad_hash", "lost":
			if a.Object != nil {
				return storage.ErrInvalidArgument
			}
			missing++
		default:
			return storage.ErrInvalidArgument
		}
	}
	// 缩略图失败仍允许发布已归档的源码与素材：只跳过下面的完整性组合校验，
	// 前面的源码、快照、对象与素材状态校验照常执行。
	thumbnailOnlyFailure := p.Status == "failed" && p.ErrorCode == "THUMBNAIL_UNAVAILABLE"
	if !thumbnailOnlyFailure && ((missing == 0 && p.Status != "complete") || (missing > 0 && p.Status != "partial")) {
		return storage.ErrInvalidArgument
	}
	return nil
}
func (s *Service) objectID(ctx context.Context, repo string, o *archiveapi.Object, md5 string) (*int64, error) {
	if o == nil {
		return nil, nil
	}
	id, err := s.repository.VerifiedObjectID(ctx, s.tx, repo, o.SHA256, o.Size, md5)
	if err != nil {
		return nil, err
	}
	return &id, nil
}

func checkFiles(p archiveapi.Publication, files []archiveapi.RepositoryFile) error {
	expected := map[string]archiveapi.RepositoryFile{p.Source.Path: p.Source.RepositoryFile}
	for _, a := range p.Assets {
		if a.Status == "ok" {
			expected[a.MD5Ext] = archiveapi.RepositoryFile{Path: a.MD5Ext, SHA256: a.SHA256, Size: a.Size}
		}
	}
	if len(files) != len(expected) {
		return storage.ErrInvalidArgument
	}
	for _, f := range files {
		if v, ok := expected[f.Path]; !ok || v != f {
			return storage.ErrInvalidArgument
		}
		delete(expected, f.Path)
	}
	return nil
}

func (s *Service) validateAttachments(ctx context.Context, p archiveapi.Publication, id int64) error {
	for i, ref := range []*archiveapi.Object{p.Thumbnail, p.RawMetadata} {
		if ref == nil {
			continue
		}
		if ref.Size < 0 || ref.Size > 16<<20 {
			return storage.ErrInvalidArgument
		}
		body, size, err := s.repository.OpenObject(ctx, p.RepoID, ref.SHA256)
		if errors.Is(err, storage.ErrObjectNotFound) || errors.Is(err, storage.ErrRepoNotFound) || errors.Is(err, storage.ErrObjectUnverified) {
			return storage.ErrObjectRequired
		}
		if err != nil {
			return err
		}
		if size != ref.Size {
			body.Close()
			return storage.ErrInvalidArgument
		}
		data, err := io.ReadAll(io.LimitReader(body, size+1))
		body.Close()
		if err != nil {
			return err
		}
		if int64(len(data)) != size || fmt.Sprintf("%x", sha256.Sum256(data)) != ref.SHA256 {
			return storage.ErrHashMismatch
		}
		if i == 0 {
			if _, err = scratch.CheckThumbnail(data); err != nil {
				return storage.ErrInvalidArgument
			}
		} else {
			var snapshot struct {
				archiveapi.Metadata
				Stats *archiveapi.Metrics `json:"stats"`
			}
			d := json.NewDecoder(bytes.NewReader(data))
			d.DisallowUnknownFields()
			if d.Decode(&snapshot) != nil || d.Decode(new(any)) != io.EOF || snapshot.ID != id || snapshot.Public == nil || !*snapshot.Public {
				return storage.ErrInvalidArgument
			}
		}
	}
	return nil
}
