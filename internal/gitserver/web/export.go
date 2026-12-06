package web

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"
	"sync"
	"time"

	pack "github.com/goplus/rescratch/internal/gitserver/export"
)

// ExportReader 必须在一个读视图中固定内容身份、文件引用及缺件，随后结束查询。
type ExportReader interface {
	GetExportPlan(context.Context, int64, string, int64) (pack.Plan, error)
	CheckExport(context.Context) error
}

func (s *server) exportVersion(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	id, err := positiveID(r.PathValue("projectId"))
	prefix := r.PathValue("versionId")
	params, qErr := queryValues(r, "format", "allowIncomplete", "historyId")
	historyID, hErr := optionalHistoryID(params)
	if err != nil || qErr != nil || hErr != nil || !versionPattern.MatchString(prefix) {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid export parameters")
		return
	}
	if format, ok := params["format"]; ok && format[0] != "zip" {
		writeError(w, r, 400, "INVALID_ARGUMENT", "only zip format is supported")
		return
	}
	allow := false
	if raw, ok := params["allowIncomplete"]; ok {
		if raw[0] != "true" && raw[0] != "false" {
			writeError(w, r, 400, "INVALID_ARGUMENT", "allowIncomplete must be true or false")
			return
		}
		allow = raw[0] == "true"
	}
	if s.exports == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.queryTimeout)
	plan, err := s.exports.GetExportPlan(ctx, id, prefix, historyID)
	cancel()
	if err != nil {
		s.readError(w, r, err)
		return
	}
	if plan.Manifest.ProjectID != id || !strings.HasPrefix(plan.Manifest.VersionID, prefix) {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	archive, err := pack.Prepare(plan)
	if err != nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	if s.archive == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	// 已有清单先确认读取器装配；缺件判断仍早于缓存条件比较。
	if archive.Incomplete() && !allow {
		writeError(w, r, 409, "VERSION_INCOMPLETE", "version contains unavailable assets")
		return
	}
	w.Header().Set("ETag", archive.ETag())
	w.Header().Set("Cache-Control", "private, no-cache")
	if matchesETag(r.Header.Values("If-None-Match"), archive.ETag()) {
		w.WriteHeader(304)
		return
	}
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	streamCtx, stop := context.WithCancel(r.Context())
	defer stop()
	timer := time.AfterFunc(s.streamIdleTimeout, stop)
	defer timer.Stop()
	touch := func() { timer.Reset(s.streamIdleTimeout) }
	output := &exportResponseWriter{ResponseWriter: w}
	writer := &progressWriter{
		writer:     output,
		controller: controller,
		timeout:    s.streamIdleTimeout,
		touch:      touch,
	}
	w.Header().Set("Content-Type", "application/zip")
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": fmt.Sprintf("%d-%s.zip", id, plan.Manifest.VersionID[:12])}))
	err = archive.Write(streamCtx, writer, func(ctx context.Context, file pack.File) (io.ReadCloser, error) {
		body, e := s.openFile(ctx, FileReference{BlobID: file.BlobID, RepoID: file.RepoID, CommitID: file.CommitID, Path: file.Path, ByteSize: file.ByteSize})
		if e != nil {
			return nil, e
		}
		if body == nil {
			return nil, ErrStorageUnavailable
		}
		touch()
		wrapped := &exportBody{body: body}
		wrapped.stop = context.AfterFunc(ctx, func() { _ = wrapped.Close() })
		var reader io.Reader = &progressReader{
			reader: body,
			ctx:    ctx,
			touch:  touch,
		}
		// ZIP 写入器会核对摘要；这里用同一套校验并通知 Storage 标记损坏，
		// 否则导出发现坏对象后索引仍是 verified，Sync 不会触发补传。
		if file.ContentHash != "" {
			validated := &validatedFileReader{reader: reader, remaining: file.ByteSize, expected: file.ContentHash}
			switch file.HashAlgorithm {
			case "md5":
				validated.digest = md5.New()
			case "sha256":
				validated.digest = sha256.New()
			default:
				return nil, ErrStorageUnavailable
			}
			validated.reader = io.TeeReader(reader, validated.digest)
			if object, ok := body.(interface{ MarkCorrupt(context.Context) error }); ok {
				validated.markCorrupt = func() {
					markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
					defer cancel()
					_ = object.MarkCorrupt(markCtx)
				}
			}
			reader = validated
		}
		return &exportProgressBody{
			exportBody: wrapped,
			reader:     reader,
		}, nil
	})
	if err != nil {
		if output.started {
			panic(http.ErrAbortHandler)
		}
		w.Header().Del("Content-Disposition")
		s.readError(w, r, err)
	}
}

type exportResponseWriter struct {
	http.ResponseWriter
	started bool
}

func (w *exportResponseWriter) Write(p []byte) (int, error) {
	w.started = true
	return w.ResponseWriter.Write(p)
}

type exportBody struct {
	body io.ReadCloser
	once sync.Once
	stop func() bool
	err  error
}

func (b *exportBody) Close() error { b.once.Do(func() { b.err = b.body.Close() }); return b.err }

type exportProgressBody struct {
	*exportBody
	reader io.Reader
}

func (b *exportProgressBody) Read(p []byte) (int, error) { return b.reader.Read(p) }
func (b *exportProgressBody) Close() error {
	if b.stop != nil {
		b.stop()
	}
	return b.exportBody.Close()
}
