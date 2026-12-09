package blobstream

import (
	"errors"
	"io"
	"time"
)

type Controller interface {
	SetWriteDeadline(time.Time) error
	Flush() error
}
type progressWriter struct {
	writer     io.Writer
	controller Controller
	timeout    time.Duration
	touch      func()
}

func (w *progressWriter) Write(p []byte) (int, error) {
	if err := w.controller.SetWriteDeadline(time.Now().Add(w.timeout)); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		return 0, err
	}
	n, err := w.writer.Write(p)
	if err != nil {
		return n, err
	}
	if err := w.controller.Flush(); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		return n, err
	}
	if err := w.controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		return n, err
	}
	if n > 0 {
		w.touch()
	}
	return n, err
}

func Writer(w io.Writer, c Controller, timeout time.Duration, touch func()) io.Writer {
	return &progressWriter{w, c, timeout, touch}
}
