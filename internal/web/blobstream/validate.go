package blobstream

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
)

// ValidatedReader 在确认末段的校验与 EOF 前不交出该段字节。
// io.ReadFull/CopyN 会忽略“读够字节时的错误”，因此不能直接读取 Storage 流。
type ValidatedReader struct {
	reader    io.Reader
	remaining int64
	done      bool
	digest    hash.Hash
	want      string
}

func (r *ValidatedReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.done {
		return 0, io.EOF
	}
	if r.remaining == 0 {
		if err := r.Finish(); err != nil {
			return 0, err
		}
		return 0, io.EOF
	}
	n, err := r.reader.Read(p[:min(int64(len(p)), r.remaining)])
	if err != nil && err != io.EOF {
		return 0, err
	}
	r.remaining -= int64(n)
	if r.digest != nil {
		r.digest.Write(p[:n])
		if r.remaining == 0 && hex.EncodeToString(r.digest.Sum(nil)) != r.want {
			return 0, errors.New("source digest mismatch")
		}
	}
	if err == io.EOF {
		if r.remaining != 0 {
			return 0, io.ErrUnexpectedEOF
		}
		r.done = true
		return n, io.EOF
	}
	if r.remaining == 0 {
		if err := r.Finish(); err != nil {
			return 0, err
		}
		return n, io.EOF
	}
	return n, nil
}

func (r *ValidatedReader) Finish() error {
	var extra [1]byte
	n, err := io.ReadFull(r.reader, extra[:])
	if n > 0 {
		return errors.New("archived object exceeds declared size")
	}
	if err != io.EOF {
		return err
	}
	r.done = true
	return nil
}

func Validate(reader io.Reader, size int64) *ValidatedReader {
	return &ValidatedReader{reader: reader, remaining: size}
}

// ValidateSource withholds the last chunk until the version digest matches.
func ValidateSource(reader io.Reader, size int64, version string) *ValidatedReader {
	return &ValidatedReader{reader: reader, remaining: size, digest: sha256.New(), want: version}
}
