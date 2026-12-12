package archivehttp

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"sync"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
)

type objectService interface {
	Snapshots() archive.RepositorySnapshots
	CheckScoped(context.Context, string, []archive.ObjectQuery, []string, string) (archive.ObjectCheckResponse, error)
	Upload(context.Context, string, string, string, int64, io.Reader) (bool, error)
	OpenObject(context.Context, string, string) (io.ReadCloser, int64, error)
	OpenFile(context.Context, string, string, string) (io.ReadCloser, int64, error)
}

func (h *storageHTTP) check(w http.ResponseWriter, r *http.Request, repoID, caller string) error {
	var body archiveapi.ObjectCheckRequest
	if !ReadJSON(w, r, &body) {
		return archive.ErrInvalidArgument
	}
	repos, prefix := h.access.Repositories(), h.access.NumberedPrefix(caller)
	if _, ok := archive.PartnerFromContext(r.Context()); ok {
		repos = nil
		prefix = ""
	}
	result, err := h.objects.CheckScoped(r.Context(), repoID, mapValues(body.Objects, func(q archiveapi.ObjectQuery) archive.ObjectQuery { return archive.ObjectQuery(q) }), repos, prefix)
	if err != nil {
		return err
	}
	WriteJSON(w, http.StatusOK, checkDTO(result))
	return nil
}

func (h *storageHTTP) upload(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	contentType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	md5Header := r.Header.Values("X-Content-MD5")
	if contentType != "application/octet-stream" || r.ContentLength < 0 ||
		(len(md5Header) != 0 && (len(md5Header) != 1 || !archive.ValidMD5(md5Header[0]))) {
		return archive.ErrInvalidArgument
	}
	controller := http.NewResponseController(w)
	// 接收正文和存储后端写入可超过服务器默认响应时限，完成后再为回执设置期限。
	if err := controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	body := &uploadReader{body: r.Body, controller: controller, timeout: h.idleTimeout}
	created, err := h.objects.Upload(r.Context(), repoID, r.PathValue("sha256"), r.Header.Get("X-Content-MD5"), r.ContentLength, body)
	if deadlineErr := controller.SetWriteDeadline(time.Now().Add(h.idleTimeout)); deadlineErr != nil && !errors.Is(deadlineErr, http.ErrNotSupported) {
		return deadlineErr
	}
	if err != nil {
		return err
	}
	status := http.StatusNoContent
	if created {
		status = http.StatusCreated
	}
	w.WriteHeader(status)
	return nil
}

type uploadReader struct {
	body       io.Reader
	controller *http.ResponseController
	timeout    time.Duration
}

func (r *uploadReader) Read(p []byte) (int, error) {
	if err := r.controller.SetReadDeadline(time.Now().Add(r.timeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return 0, err
	}
	return r.body.Read(p)
}

func (h *storageHTTP) file(w http.ResponseWriter, r *http.Request, repoID, _ string) error {
	query := r.URL.Query()["path"]
	if len(query) != 1 {
		return archive.ErrInvalidArgument
	}
	return h.streamObject(w, r, func(ctx context.Context) (io.ReadCloser, int64, error) {
		return h.objects.OpenFile(ctx, repoID, r.PathValue("commitId"), query[0])
	})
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
