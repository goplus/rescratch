package web

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"

	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/source/scratch"
	pack "github.com/goplus/rescratch/internal/web/export"
	"github.com/goplus/rescratch/internal/web/query"
	"golang.org/x/sync/errgroup"
)

// Stage only cold files. Their sizes and digests must be known before the
// response headers are sent. Never fetch the same object twice for an export.
func prepareMirrors(parent context.Context, p *pack.Plan, read func(context.Context, string, string, io.Writer) (int64, error)) (string, error) {
	dir := ""
	var total atomic.Int64
	group, ctx := errgroup.WithContext(parent)
	// Three simultaneous exports leave three of twelve slots for previews.
	group.SetLimit(3)
	failures := make([]string, len(p.Files))
	for i := range p.Files {
		f := &p.Files[i]
		if !f.OnDemand {
			continue
		}
		if dir == "" {
			var err error
			dir, err = os.MkdirTemp("", "rescratch-export-*")
			if err != nil {
				return "", err
			}
		}

		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !scratch.ValidMD5Ext(f.Path) {
				return ErrStorageUnavailable
			}
			path := filepath.Join(dir, f.Path)
			file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return err
			}
			size, err := read(ctx, f.DownloadURL, f.Path, file)
			if closeErr := file.Close(); closeErr != nil {
				return closeErr
			}
			if err != nil {
				if removeErr := os.Remove(path); removeErr != nil {
					return removeErr
				}
			}
			switch {
			case errors.Is(err, query.ErrAssetNotFound):
				failures[i] = "missing"
				return nil
			case errors.Is(err, query.ErrMirrorDigest):
				failures[i] = "bad_hash"
				return nil
			case err != nil:
				return err
			}
			if total.Add(size) > 512<<20 {
				return ErrStorageUnavailable
			}
			f.ByteSize = size
			f.OnDemand = false
			f.Staged = true
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		if dir != "" {
			os.RemoveAll(dir)
		}
		return "", err
	}
	if dir != "" {
		files := p.Files[:0]
		for i, f := range p.Files {
			if failures[i] != "" {
				p.Manifest.MissingAssets = append(p.Manifest.MissingAssets, api.MissingAssetResponse{MD5Ext: f.Path, Reason: failures[i]})
			} else {
				files = append(files, f)
			}
		}
		p.Files = files
	}
	return dir, nil
}

func openPrepared(dir string, f pack.File) (io.ReadCloser, error) {
	if dir == "" || !scratch.ValidMD5Ext(f.Path) {
		return nil, ErrStorageUnavailable
	}
	return os.Open(filepath.Join(dir, f.Path))
}
