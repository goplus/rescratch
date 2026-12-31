package web

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/source/scratch"
	"github.com/goplus/rescratch/internal/web/blobstream"
	pack "github.com/goplus/rescratch/internal/web/export"
	"github.com/goplus/rescratch/internal/web/query"
)

// ExportReader 必须在一个读视图中固定内容身份、文件引用及缺件，随后结束查询。
type ExportReader interface {
	GetExportPlan(context.Context, int64, string, int64) (pack.Plan, error)
	CheckExport(context.Context) error
}

// Hold a slot through streaming so slow clients cannot pin unlimited temp files.
var mirrorExports = make(chan struct{}, 3)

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
	native := params.Get("format") == "scratch"
	if params.Has("format") && !native && params.Get("format") != "zip" {
		writeError(w, r, 400, "INVALID_ARGUMENT", "format must be zip or scratch")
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
	if native && allow {
		writeError(w, r, 400, "INVALID_ARGUMENT", "scratch requires complete assets")
		return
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
	if slices.ContainsFunc(plan.Files, func(f pack.File) bool { return f.OnDemand }) {
		select {
		case mirrorExports <- struct{}{}:
			defer func() { <-mirrorExports }()
		default:
			s.readError(w, r, ErrStorageUnavailable)
			return
		}
	}
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Now().Add(130 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	mirrorCtx, stopMirror := context.WithTimeout(r.Context(), 2*time.Minute)
	dir, err := prepareMirrors(mirrorCtx, &plan, query.ReadMirrorAsset)
	stopMirror()
	if err != nil {
		s.readError(w, r, err)
		return
	}
	if dir != "" {
		defer os.RemoveAll(dir)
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
		missing := make(map[string]string, len(plan.Manifest.MissingAssets))
		for _, a := range plan.Manifest.MissingAssets {
			missing[a.MD5Ext] = a.Reason
		}
		writeJSON(w, 409, api.APIErrorResponse{Code: "VERSION_INCOMPLETE", Message: "version contains unavailable assets", RequestID: w.Header().Get("X-Request-ID"), Details: missing})
		return
	}
	ext, contentType, etag := "zip", "application/zip", archive.ETag()
	write := archive.Write
	if native {
		ext = scratch.NativeExtension(plan.Manifest.Format)
		if ext == "" {
			writeError(w, r, 422, "UNSUPPORTED_PROJECT_FORMAT", "unsupported Scratch format")
			return
		}
		if ext == "sb" {
			contentType = "application/octet-stream"
		}
		etag = archive.ScratchETag()
		write = archive.WriteScratch
	}
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "private, no-cache")
	if matchesETag(r.Header.Values("If-None-Match"), etag) {
		w.WriteHeader(304)
		return
	}
	if err := controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	streamCtx, stop := context.WithCancelCause(r.Context())
	defer stop(nil)
	timer := time.AfterFunc(s.streamIdleTimeout, func() { stop(context.DeadlineExceeded) })
	defer timer.Stop()
	touch := func() { timer.Reset(s.streamIdleTimeout) }
	output := &exportResponseWriter{ResponseWriter: w}
	writer := blobstream.Writer(output, controller, s.streamIdleTimeout, touch)
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": fmt.Sprintf("%d-%s.%s", id, plan.Manifest.VersionID[:12], ext)}))
	err = write(streamCtx, writer, func(ctx context.Context, file pack.File) (io.ReadCloser, error) {
		if file.Staged {
			return openPrepared(dir, file)
		}
		ref := FileReference{Data: file.Data, DownloadURL: file.DownloadURL, RepoID: file.RepoID, SHA256: file.SHA256, ByteSize: file.ByteSize}
		// Cold assets are already staged. A slow client may outlive a stored asset's signature.
		if file.DownloadURL != "" && scratch.ValidMD5Ext(file.Path) && expiresSoon(file.DownloadURL) {
			if s.history == nil {
				return nil, ErrStorageUnavailable
			}
			fresh, err := s.history.GetVersionAsset(ctx, id, plan.Manifest.VersionID, file.Path, historyID)
			if err != nil {
				return nil, err
			}
			if fresh.Path != file.Path || fresh.ByteSize != file.ByteSize || checkFile(fresh) != nil {
				return nil, ErrStorageUnavailable
			}
			ref = fresh
		}
		body, e := s.openFile(ctx, ref)
		if e != nil {
			return nil, e
		}
		touch()
		wrapped := &exportBody{body: body}
		wrapped.stop = context.AfterFunc(ctx, func() { _ = wrapped.Close() })
		var reader io.Reader = blobstream.Reader(ctx, body, touch)
		return &exportProgressBody{
			exportBody: wrapped,
			reader:     reader,
		}, nil
	})
	if err != nil {
		if output.started {
			panic(http.ErrAbortHandler)
		}
		if context.Cause(streamCtx) == context.DeadlineExceeded {
			err = context.DeadlineExceeded
		}
		w.Header().Del("Content-Disposition")
		if errors.Is(err, scratch.ErrInvalidProject) {
			writeError(w, r, 422, "PROJECT_CONVERSION_FAILED", "invalid Scratch project or asset references")
			return
		}
		s.readError(w, r, err)
	}
}

func expiresSoon(location string) bool {
	u, err := url.Parse(location)
	if err != nil {
		return true
	}
	deadline, err := strconv.ParseInt(u.Query().Get("e"), 10, 64)
	return err == nil && deadline <= time.Now().Add(15*time.Second).Unix()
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
