package blobstream

import (
	"context"
	"io"
)

type progressReader struct {
	reader io.Reader
	ctx    context.Context
	touch  func()
}

func (r *progressReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.reader.Read(p)
	if n > 0 {
		r.touch()
	}
	return n, err
}

func Reader(ctx context.Context, reader io.Reader, touch func()) io.Reader {
	return &progressReader{reader, ctx, touch}
}
