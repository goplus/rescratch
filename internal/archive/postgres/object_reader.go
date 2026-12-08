package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"time"
)

// A length-limited consumer (including io.CopyN) may discard an error returned
// alongside the last bytes. Verify length, SHA-256 and EOF before releasing them.
type objectReader struct {
	io.ReadCloser
	ctx       context.Context
	store     *Objects
	object    indexedObject
	expected  string
	digest    hash.Hash
	remaining int64
	terminal  error
}

func (s *Objects) verifiedReader(ctx context.Context, object indexedObject, digest string, body io.ReadCloser) (io.ReadCloser, int64, error) {
	r := &objectReader{ReadCloser: body, ctx: ctx, store: s, object: object, expected: digest, digest: sha256.New(), remaining: object.size}
	if object.size == 0 {
		// No caller is required to call Read for an empty response.
		if _, err := r.Read(make([]byte, 1)); err != io.EOF {
			body.Close()
			return nil, 0, err
		}
	}
	return r, object.size, nil
}

func (r *objectReader) Read(buf []byte) (int, error) {
	if len(buf) == 0 {
		return 0, nil
	}
	if r.terminal != nil {
		return 0, r.terminal
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	var n int
	var err error
	if r.remaining > 0 {
		n, err = r.ReadCloser.Read(buf[:min(int64(len(buf)), r.remaining)])
		if err != nil && err != io.EOF {
			r.terminal = err
			return 0, err
		}
		r.digest.Write(buf[:n])
		r.remaining -= int64(n)
		if r.remaining > 0 {
			if err == io.EOF {
				return r.reject(errObjectSize)
			}
			return n, nil
		}
	}
	if err != io.EOF {
		var extra [1]byte
		count, err := io.ReadFull(r.ReadCloser, extra[:])
		if count > 0 {
			return r.reject(errObjectSize)
		}
		if err != io.EOF {
			r.terminal = err
			return 0, err
		}
	}
	if hex.EncodeToString(r.digest.Sum(nil)) != r.expected {
		return r.reject(errObjectDigest)
	}
	r.terminal = io.EOF
	return n, io.EOF
}

func (r *objectReader) reject(cause error) (int, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), time.Second)
	defer cancel()
	r.terminal = errors.Join(ErrObjectUnverified, cause, r.store.recordObjectFailure(ctx, r.object, cause))
	return 0, r.terminal
}
