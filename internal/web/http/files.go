package web

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/source/scratch"
	"github.com/goplus/rescratch/internal/web/blobstream"
	"github.com/goplus/rescratch/internal/web/query"
)

// BlobReader 由 Storage 适配器实现。必须读取指定不可变对象，恢复原始字节、
// 响应上下文取消；对象已丢失时返回 ErrArchivedObjectLost，不得转读最新 refs。
// 读取校验失败须由 Read 返回（可同时返回数据）；只有校验成功才返回 EOF。
type BlobReader interface {
	OpenObject(context.Context, string, string) (io.ReadCloser, int64, error)
}

type FileReference = query.FileReference
type SourceReference = query.SourceReference

func (s *server) rawFile(w http.ResponseWriter, r *http.Request) {
	id, prefix, historyID, ok := s.versionRequest(w, r)
	if !ok {
		return
	}
	if s.history == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.queryTimeout)
	source, err := s.history.GetVersionSource(ctx, id, prefix, historyID)
	cancel()
	if err != nil {
		s.readError(w, r, err)
		return
	}
	if source.File == nil || source.File.ByteSize != source.ByteSize || len(source.VersionID) != 64 || !versionPattern.MatchString(source.VersionID) {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	if err := checkFile(*source.File); err != nil {
		s.readError(w, r, err)
		return
	}
	if s.archive == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	etag := `"` + source.VersionID + `"`
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "private, no-cache")
	if matchesETag(r.Header.Values("If-None-Match"), etag) {
		// 304 不能只看清单里的摘要：对象可能已被标记损坏，此时按不可用处理。
		if source.File.CommitID != "" {
			if s.marker != nil {
				checkCtx, checkCancel := context.WithTimeout(r.Context(), s.queryTimeout)
				state, checkErr := s.marker.FileStatus(checkCtx, source.File.RepoID, source.File.SHA256)
				checkCancel()
				if checkErr != nil || state != "verified" {
					s.readError(w, r, ErrStorageUnavailable)
					return
				}
			}
		}
		w.WriteHeader(http.StatusNotModified)
		return
	}
	name, kind := sourceFile(source.Format)
	s.sendFile(w, r, *source.File, fmt.Sprintf("%d-%s-%s", id, source.VersionID[:12], name), kind, false, "", false)
}

func (s *server) assetFile(w http.ResponseWriter, r *http.Request) {
	id, prefix, historyID, ok := s.versionRequest(w, r)
	if !ok {
		return
	}
	name := r.PathValue("md5ext")
	if !scratch.ValidMD5Ext(name) {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid asset filename")
		return
	}
	if s.history == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.queryTimeout)
	ref, err := s.history.GetVersionAsset(ctx, id, prefix, name, historyID)
	cancel()
	if err != nil {
		s.readError(w, r, err)
		return
	}
	s.sendFile(w, r, ref, name, scratch.AssetContentType(name), s.preview, name, false)
}

func (s *server) thumbnail(w http.ResponseWriter, r *http.Request) {
	if !getOnly(w, r) {
		return
	}
	id, err := positiveID(r.PathValue("projectId"))
	params, pErr := queryValues(r, "historyId")
	if err != nil || pErr != nil {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid project or query parameters")
		return
	}
	var historyID *int64
	if raw, ok := params["historyId"]; ok {
		n, e := positiveID(raw[0])
		if e != nil {
			writeError(w, r, 400, "INVALID_ARGUMENT", "historyId must be a positive int64")
			return
		}
		historyID = &n
	}
	if s.history == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.queryTimeout)
	ref, err := s.history.GetThumbnail(ctx, id, historyID)
	cancel()
	if err != nil {
		s.readError(w, r, err)
		return
	}
	s.sendFile(w, r, ref, fmt.Sprintf("%d-thumbnail", id), "", s.preview, "", false)
}

func checkFile(ref FileReference) error {
	if ref.VerificationStatus == "missing" {
		return ErrArchivedObjectLost
	}
	if (ref.Data == nil && ref.DownloadURL == "" && (ref.RepoID == "" || ref.SHA256 == "")) || ref.ByteSize < 0 || ref.VerificationStatus != "verified" {
		return ErrStorageUnavailable
	}
	return nil
}

func (s *server) openFile(ctx context.Context, ref FileReference) (io.ReadCloser, error) {
	if ref.Data != nil {
		return io.NopCloser(bytes.NewReader(ref.Data)), nil
	}
	if ref.DownloadURL != "" {
		return query.OpenWorkFile(ctx, ref.DownloadURL, ref.ByteSize)
	}
	body, size, err := s.archive.OpenObject(ctx, ref.RepoID, ref.SHA256)
	if err != nil {
		return nil, err
	}
	if body == nil {
		return nil, ErrStorageUnavailable
	}
	if size != ref.ByteSize {
		body.Close()
		return nil, ErrStorageUnavailable
	}
	return body, nil
}

func (s *server) sendFile(w http.ResponseWriter, r *http.Request, ref FileReference, name, kind string, preview bool, asset string, avatar bool) {
	if avatar && (ref.ByteSize <= 0 || ref.ByteSize > scratch.MaxAvatarBytes) {
		s.readError(w, r, query.ErrAvatarNotFound)
		return
	}
	if err := checkFile(ref); err != nil {
		s.readError(w, r, err)
		return
	}
	if s.archive == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	if avatar {
		etag := `"` + ref.SHA256 + `"`
		if matchesETag(r.Header.Values("If-None-Match"), etag) {
			w.Header().Set("ETag", etag)
			w.Header().Set("Cache-Control", "private, no-cache")
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}
	// 将整次响应的 WriteTimeout 改为空闲期限，持续有进度的下载可以超过 30 秒。
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	timer := time.AfterFunc(s.streamIdleTimeout, func() { cancel(context.DeadlineExceeded) })
	defer timer.Stop()
	touch := func() { timer.Reset(s.streamIdleTimeout) }
	body, err := s.openFile(ctx, ref)
	if err != nil {
		if context.Cause(ctx) == context.DeadlineExceeded {
			err = context.DeadlineExceeded
		}
		var remote interface{ HTTPStatus() int }
		if avatar && (errors.Is(err, ErrArchivedObjectLost) || (errors.As(err, &remote) && remote.HTTPStatus() == http.StatusNotFound)) {
			err = query.ErrAvatarNotFound
		}
		if ref.ByteSize == 0 && archiveapi.IsUnavailable(err) {
			slog.Error("empty archived file read failed", "requestId", w.Header().Get("X-Request-ID"), "error", err)
		}
		s.readError(w, r, err)
		return
	}
	touch()
	var closeOnce sync.Once
	closeBody := func() { closeOnce.Do(func() { _ = body.Close() }) }
	defer closeBody()
	stopClose := context.AfterFunc(ctx, closeBody)
	defer stopClose()
	reader := blobstream.Validate(blobstream.Reader(ctx, body, touch), ref.ByteSize)
	// 头像需完整解码，其他文件先预读签名并捕获首段读取失败。
	prefixSize := min(ref.ByteSize, 512)
	if avatar {
		prefixSize = ref.ByteSize
	}
	prefix := make([]byte, prefixSize)
	if _, err := io.ReadFull(reader, prefix); err != nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	if ref.ByteSize == 0 {
		if err := reader.Finish(); err != nil {
			slog.Error("empty archived file read failed", "requestId", w.Header().Get("X-Request-ID"), "error", err)
			s.readError(w, r, ErrStorageUnavailable)
			return
		}
	}
	var source io.Reader = io.MultiReader(bytes.NewReader(prefix), reader)
	disposition := "attachment"
	if kind == "" {
		kind = thumbnailContentType(prefix)
	}
	if avatar {
		if !scratch.ValidAvatar(prefix) {
			s.readError(w, r, query.ErrAvatarNotFound)
			return
		}
		w.Header().Set("ETag", `"`+ref.SHA256+`"`)
	}
	if preview {
		if asset == "" {
			if kind != "application/octet-stream" {
				disposition = "inline"
			}
		} else if path.Ext(asset) == ".svg" && ref.ByteSize <= 2<<20 {
			// 预览前完整检查 XML；超过上限的 SVG 仍可通过下载端点读取。
			data, e := io.ReadAll(io.LimitReader(source, ref.ByteSize+1))
			if e != nil || int64(len(data)) != ref.ByteSize {
				s.readError(w, r, ErrStorageUnavailable)
				return
			}
			source = bytes.NewReader(data)
			if validSVG(data) {
				disposition = "inline"
			} else {
				kind = "application/octet-stream"
			}
		} else if previewContentType(asset, prefix) == kind && kind != "application/octet-stream" {
			disposition = "inline"
		} else {
			kind = "application/octet-stream"
		}
	}
	w.Header().Set("Content-Type", kind)
	w.Header().Set("Cache-Control", "private, no-cache")
	w.Header().Set("Content-Disposition", mime.FormatMediaType(disposition, map[string]string{"filename": name}))
	w.Header().Set("Content-Length", fmt.Sprint(ref.ByteSize))
	if path.Ext(asset) == ".svg" {
		w.Header().Set("Content-Security-Policy", "sandbox; default-src 'none'")
	}
	w.WriteHeader(http.StatusOK)
	writer := blobstream.Writer(w, controller, s.streamIdleTimeout, touch)
	if _, err := io.CopyN(writer, source, ref.ByteSize); err != nil {
		// 已输出 200 后不能追加 JSON，也不能让客户端误以为短文件已完整返回。
		panic(http.ErrAbortHandler)
	}
}

func sourceFile(format string) (string, string) {
	return scratch.SourceFile(format)
}

func thumbnailContentType(prefix []byte) string {
	// 缩略图只允许四种栅格格式内联；SVG 与未知容器保持附件下载。
	kind := http.DetectContentType(prefix)
	switch kind {
	case "image/png", "image/jpeg", "image/gif", "image/webp":
		return kind
	}
	return "application/octet-stream"
}

func previewContentType(name string, prefix []byte) string {
	kind := http.DetectContentType(prefix)
	if path.Ext(name) == ".mp3" && mp3FrameHeader(prefix) {
		kind = "audio/mpeg"
	}
	if kind == "audio/wave" {
		kind = "audio/wav"
	}
	if scratch.AssetContentType(name) == kind {
		return kind
	}
	return "application/octet-stream"
}

// mp3FrameHeader 补充 DetectContentType 未识别的无 ID3 MPEG Layer III 帧头。
// 仅检查文件开头的同步位及合法字段，不扫描正文寻找偶然匹配的字节。
func mp3FrameHeader(prefix []byte) bool {
	return len(prefix) >= 4 && prefix[0] == 0xff && prefix[1]&0xe0 == 0xe0 &&
		(prefix[1]>>3)&3 != 1 && // MPEG 版本 01 为保留值。
		(prefix[1]>>1)&3 == 1 && // Layer III，排除其他 MPEG 音频层。
		prefix[2]>>4 != 15 && // 比特率 1111 为保留值，0000 允许自由格式。
		(prefix[2]>>2)&3 != 3 && // 采样率 11 为保留值。
		prefix[3]&3 != 2 // emphasis 10 为保留值。
}

func matchesETag(values []string, etag string) bool {
	etag = strings.TrimPrefix(etag, "W/")
	value := strings.Trim(strings.Join(values, ","), " \t")
	if value == "*" {
		return true
	}
	matched := false
	for value != "" {
		value = strings.TrimLeft(value, " \t,")
		if value == "" {
			break
		}
		value = strings.TrimPrefix(value, "W/")
		if len(value) < 2 || value[0] != '"' {
			return false
		}
		end := 1
		for end < len(value) && value[end] != '"' {
			// RFC 9110 entity-tag：逗号与反斜杠均是引号内的普通字符。
			if value[end] < 0x21 || value[end] == 0x7f {
				return false
			}
			end++
		}
		if end == len(value) {
			return false
		}
		matched = matched || value[:end+1] == etag
		value = strings.TrimLeft(value[end+1:], " \t")
		if value != "" && value[0] != ',' {
			return false
		}
	}
	return matched
}

func validSVG(data []byte) bool {
	// UTF-8 BOM 不属于 XML 声明之前的文档内容。
	data = bytes.TrimPrefix(data, []byte{0xef, 0xbb, 0xbf})
	d := xml.NewDecoder(bytes.NewReader(data))
	depth := 0
	root := false
	for {
		offset := d.InputOffset()
		token, err := d.Token()
		if err == io.EOF {
			return root && depth == 0
		}
		if err != nil {
			return false
		}
		switch t := token.(type) {
		case xml.Directive:
			return false
		case xml.StartElement:
			// encoding/xml 的严格模式不会拒绝同一元素上的重复属性。
			attributes := make(map[xml.Name]struct{}, len(t.Attr))
			for _, attr := range t.Attr {
				if _, exists := attributes[attr.Name]; exists {
					return false
				}
				attributes[attr.Name] = struct{}{}
			}
			if depth == 0 {
				if root || t.Name.Local != "svg" || t.Name.Space != "http://www.w3.org/2000/svg" {
					return false
				}
				root = true
			}
			depth++
		case xml.EndElement:
			depth--
		case xml.CharData:
			if depth == 0 && strings.TrimSpace(string(t)) != "" {
				return false
			}
		case xml.ProcInst:
			if t.Target != "xml" || offset != 0 {
				return false
			}
		}
	}
}
