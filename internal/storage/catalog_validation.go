package storage

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"image/png"
	"io"
	"regexp"
	"slices"

	"github.com/goplus/rescratch/api/catalog"
	"github.com/goplus/rescratch/internal/source/scratch"
	"github.com/goplus/rescratch/model"
)

var assetPathPattern = regexp.MustCompile(`^[a-f0-9]{32}[.][a-z0-9]{1,16}$`)
var errPublicationMismatch = errors.New("publication ID already has a different request")
var errPublicationNotFound = errors.New("publication not found")

func validatePublication(id int64, p *catalog.Publication) error {
	if p.ObservedAt.IsZero() || p.RepoID != scratchRepo(id) {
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
	if p.Result != "ok" {
		if (p.Status != "failed" || p.Result != "error") && (p.Status != "inaccessible" || p.Result != "gone") {
			return ErrInvalidArgument
		}
		if p.Source != nil || p.Snapshot != nil || len(p.Assets) > 0 || (p.Metadata == nil && (p.Thumbnail != nil || p.RawMetadata != nil)) {
			return ErrInvalidArgument
		}
		return nil
	}
	if p.Source == nil || p.Metadata == nil || p.Snapshot == nil {
		return ErrInvalidArgument
	}
	switch p.Source.Format {
	case model.ProjectFormatScratch3JSON, model.ProjectFormatScratch2JSON, model.ProjectFormatSB2Zip, model.ProjectFormatScratch1, model.ProjectFormatUnknown:
	default:
		return ErrInvalidArgument
	}
	filename, _ := scratch.SourceFile(string(p.Source.Format))
	if filename != p.Source.Path {
		return ErrInvalidArgument
	}
	if p.Snapshot.Kind == "reuse" {
		if !identifierPattern.MatchString(p.Snapshot.CommitID) || p.Snapshot.ExpectedHead != nil || len(p.Snapshot.Files) > 0 {
			return ErrInvalidArgument
		}
	} else if p.Snapshot.Kind == "replace" {
		if p.Snapshot.CommitID != "" {
			return ErrInvalidArgument
		}
		slices.SortFunc(p.Snapshot.Files, func(a, b model.RepositoryFile) int { return cmp.Compare(a.Path, b.Path) })
		if _, _, err := canonicalManifest(p.Snapshot.Files); err != nil {
			return err
		}
	} else {
		return ErrInvalidArgument
	}
	slices.SortFunc(p.Assets, func(a, b catalog.Asset) int { return cmp.Compare(a.MD5Ext, b.MD5Ext) })
	missing := 0
	for i, a := range p.Assets {
		if !assetPathPattern.MatchString(a.MD5Ext) || (i > 0 && p.Assets[i-1].MD5Ext == a.MD5Ext) {
			return ErrInvalidArgument
		}
		switch a.Status {
		case "ok":
			if a.Object == nil {
				return ErrInvalidArgument
			}
		case "missing", "bad_hash", "lost":
			if a.Object != nil {
				return ErrInvalidArgument
			}
			missing++
		default:
			return ErrInvalidArgument
		}
	}
	if p.Status == "failed" && p.ErrorCode == "THUMBNAIL_UNAVAILABLE" {
		return nil
	}
	if (missing == 0 && p.Status != "complete") || (missing > 0 && p.Status != "partial") {
		return ErrInvalidArgument
	}
	return nil
}
func objectID(ctx context.Context, tx *sql.Tx, repo string, o *catalog.Object, md5 string) (*int64, error) {
	if o == nil {
		return nil, nil
	}
	if !sha256Pattern.MatchString(o.SHA256) || o.Size < 0 {
		return nil, ErrInvalidArgument
	}
	var id int64
	err := tx.QueryRowContext(ctx, `SELECT b.blob_id FROM mirror.repository_objects r JOIN mirror.blobs b USING(blob_id)
 WHERE r.repo_id=$1 AND r.sha256=$2 AND b.byte_size=$3 AND b.verification_status='verified' AND b.storage_encoding='identity'
 AND ($4='' OR (b.blob_kind='asset' AND b.hash_algorithm='md5' AND b.content_hash=$4)
      OR EXISTS(SELECT 1 FROM mirror.blob_digests d WHERE d.blob_id=b.blob_id AND d.algorithm='md5' AND d.digest=$4))`, repo, o.SHA256, o.Size, md5).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrObjectRequired
	}
	return &id, err
}
func checkFiles(p catalog.Publication, files []model.RepositoryFile) error {
	expected := map[string]model.RepositoryFile{p.Source.Path: p.Source.RepositoryFile}
	for _, a := range p.Assets {
		if a.Status == "ok" {
			expected[a.MD5Ext] = model.RepositoryFile{Path: a.MD5Ext, SHA256: a.SHA256, Size: a.Size}
		}
	}
	if len(files) != len(expected) {
		return ErrInvalidArgument
	}
	for _, f := range files {
		if v, ok := expected[f.Path]; !ok || v != f {
			return ErrInvalidArgument
		}
		delete(expected, f.Path)
	}
	return nil
}

func (s *Objects) validateAttachments(ctx context.Context, p catalog.Publication, id int64) error {
	for i, ref := range []*catalog.Object{p.Thumbnail, p.RawMetadata} {
		if ref == nil {
			continue
		}
		if ref.Size < 0 || ref.Size > 16<<20 {
			return ErrInvalidArgument
		}
		body, size, err := s.OpenObject(ctx, p.RepoID, ref.SHA256)
		if errors.Is(err, ErrObjectNotFound) || errors.Is(err, ErrRepoNotFound) {
			return ErrObjectRequired
		}
		if err != nil {
			return err
		}
		if size != ref.Size {
			body.Close()
			return ErrInvalidArgument
		}
		data, err := io.ReadAll(io.LimitReader(body, size+1))
		body.Close()
		if err != nil {
			return err
		}
		if int64(len(data)) != size || fmt.Sprintf("%x", sha256.Sum256(data)) != ref.SHA256 {
			return ErrHashMismatch
		}
		if i == 0 {
			cfg, err := png.DecodeConfig(bytes.NewReader(data))
			if err != nil || cfg.Width > 480 || cfg.Height > 360 {
				return ErrInvalidArgument
			}
			if _, err = png.Decode(bytes.NewReader(data)); err != nil {
				return ErrInvalidArgument
			}
		} else {
			var snapshot struct {
				catalog.Metadata
				Stats *catalog.Metrics `json:"stats"`
			}
			d := json.NewDecoder(bytes.NewReader(data))
			d.DisallowUnknownFields()
			if d.Decode(&snapshot) != nil || d.Decode(new(any)) != io.EOF || snapshot.ID != id || snapshot.Public == nil || !*snapshot.Public {
				return ErrInvalidArgument
			}
		}
	}
	return nil
}
