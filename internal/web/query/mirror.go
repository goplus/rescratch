package query

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/goplus/rescratch/internal/source/scratch"
)

// Bound simultaneous cold reads across all previews and exports.
var mirrorReads = make(chan struct{}, 12)

var ErrMirrorDigest = errors.New("mirror asset checksum mismatch")

// A mirror miss may return a placeholder with HTTP 200. Validate before
// returning any bytes to a browser or starting an export.
func readMirror(ctx context.Context, location string, limit int64) ([]byte, error) {
	select {
	case mirrorReads <- struct{}{}:
		defer func() { <-mirrorReads }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	if err != nil || req.URL.Scheme != "https" || req.URL.Host == "" || req.URL.User != nil {
		return nil, ErrStorageUnavailable
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := workHTTP.Do(req)
	if err != nil {
		return nil, ErrStorageUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode == 404 {
		return nil, ErrAssetNotFound
	}
	if resp.StatusCode != 200 || resp.ContentLength > limit {
		return nil, ErrStorageUnavailable
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(data) == 0 || int64(len(data)) > limit {
		return nil, ErrStorageUnavailable
	}
	return data, nil
}

func ReadMirrorAsset(ctx context.Context, location, name string) ([]byte, error) {
	if !scratch.ValidMD5Ext(name) {
		return nil, ErrAssetNotFound
	}
	data, err := readMirror(ctx, location, 16<<20)
	if err != nil {
		return nil, err
	}
	if fmt.Sprintf("%x", md5.Sum(data)) != name[:32] {
		return nil, ErrMirrorDigest
	}
	return data, nil
}

func (s *Reader) image(ctx context.Context, id int64, kind string, missing error) (FileReference, error) {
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
