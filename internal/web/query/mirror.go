package query

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/goplus/rescratch/internal/source/scratch"
)

// Bound simultaneous cold reads across all previews and exports.
var mirrorReads = make(chan struct{}, 12)

var ErrMirrorDigest = errors.New("mirror asset checksum mismatch")

// A mirror miss may return a placeholder with HTTP 200. Validate before
// returning any bytes to a browser or starting an export.
func copyMirror(ctx context.Context, location string, limit int64, dst io.Writer) (int64, error) {
	select {
	case mirrorReads <- struct{}{}:
		defer func() { <-mirrorReads }()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	if err != nil || req.URL.Scheme != "https" || req.URL.Host == "" || req.URL.User != nil {
		return 0, ErrStorageUnavailable
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := workHTTP.Do(req)
	if err != nil {
		return 0, ErrStorageUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode == 404 {
		return 0, ErrAssetNotFound
	}
	if resp.StatusCode != 200 || resp.ContentLength > limit {
		return 0, ErrStorageUnavailable
	}
	n, err := io.Copy(dst, io.LimitReader(resp.Body, limit+1))
	if err != nil || n == 0 || n > limit {
		return 0, ErrStorageUnavailable
	}
	return n, nil
}

func readMirror(ctx context.Context, location string, limit int64) ([]byte, error) {
	var buf bytes.Buffer
	_, err := copyMirror(ctx, location, limit, &buf)
	if err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// CopyMirrorAsset writes to private staging only. Discard the output on any error.
func CopyMirrorAsset(ctx context.Context, location, name string, dst io.Writer) (int64, error) {
	if !scratch.ValidMD5Ext(name) {
		return 0, ErrAssetNotFound
	}
	digest := md5.New()
	n, err := copyMirror(ctx, location, 16<<20, io.MultiWriter(dst, digest))
	if err != nil {
		return 0, err
	}
	if fmt.Sprintf("%x", digest.Sum(nil)) != name[:32] {
		return 0, ErrMirrorDigest
	}
	return n, nil
}

func ReadMirrorAsset(ctx context.Context, location, name string) ([]byte, error) {
	var buf bytes.Buffer
	if _, err := CopyMirrorAsset(ctx, location, name, &buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (s *Reader) image(ctx context.Context, id int64, kind string, missing error) (FileReference, error) {
	// Visibility is checked on every request before this short cache.
	return s.images.load(ctx, fmt.Sprintf("%s/%d", kind, id), 16<<20, 30*time.Second, func(fetchCtx context.Context) (FileReference, int, error) {
		ref, err := s.fetchImage(fetchCtx, id, kind, missing)
		return ref, cap(ref.Data), err
	})
}

func (s *Reader) fetchImage(ctx context.Context, id int64, kind string, missing error) (FileReference, error) {
	f, err := s.Client.Image(ctx, id, kind)
	if err != nil || !f.OnDemand {
		return FileReference{}, ErrStorageUnavailable
	}
	limit := int64(8 << 20)
	if kind == "avatar" {
		limit = scratch.MaxAvatarBytes
	}
	data, err := readMirror(ctx, f.URL, limit)
	if errors.Is(err, ErrAssetNotFound) {
		return FileReference{}, missing
	}
	if err != nil {
		return FileReference{}, err
	}
	image, err := scratch.CheckThumbnail(data)
	if err != nil || image.Width == 0 || image.Height == 0 || image.Format == "svg" || kind == "avatar" && (image.Width != 90 || image.Height != 90 || image.Format == "webp") {
		return FileReference{}, missing
	}
	return FileReference{Data: data, SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), ByteSize: int64(len(data)), VerificationStatus: "verified"}, nil
}
