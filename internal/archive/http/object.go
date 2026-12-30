package archivehttp

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"
)

type objectService interface {
	OpenObject(context.Context, string, string) (io.ReadCloser, int64, error)
}

func (h *storageHTTP) object(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	return h.streamObject(w, r, func(ctx context.Context) (io.ReadCloser, int64, error) {
		return h.objects.OpenObject(ctx, repoID, r.PathValue("sha256"))
	})
}

func (h *storageHTTP) streamObject(w http.ResponseWriter, r *http.Request, open func(context.Context) (io.ReadCloser, int64, error)) error {
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	timer := time.AfterFunc(h.idleTimeout, cancel)
	defer timer.Stop()
	body, size, err := open(ctx)
	if err != nil {
		_ = controller.SetWriteDeadline(time.Now().Add(h.idleTimeout))
		return err
	}
	closeBody := sync.OnceFunc(func() { _ = body.Close() })
	defer closeBody()
	stopClose := context.AfterFunc(ctx, closeBody)
	defer stopClose()
	timer.Reset(h.idleTimeout)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	w.WriteHeader(http.StatusOK)
	if r.Method == http.MethodHead {
		return nil
	}
	writer := &downloadWriter{w: w, controller: controller, timer: timer, timeout: h.idleTimeout}
	if _, err := io.CopyN(writer, body, size); err != nil {
		// 响应头已发出，终止流，让客户端能识别不完整的响应。
		panic(http.ErrAbortHandler)
	}
	return nil
}

type downloadWriter struct {
	w          http.ResponseWriter
	controller *http.ResponseController
	timer      *time.Timer
	timeout    time.Duration
}

func (w *downloadWriter) Write(p []byte) (int, error) {
	if err := w.controller.SetWriteDeadline(time.Now().Add(w.timeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return 0, err
	}
	n, err := w.w.Write(p)
	if err == nil {
		err = w.controller.Flush()
		if errors.Is(err, http.ErrNotSupported) {
			err = nil
		}
	}
	if err == nil {
		w.timer.Reset(w.timeout)
	}
	return n, err
}
