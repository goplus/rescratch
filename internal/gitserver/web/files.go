package web

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/goplus/rescratch/internal/gitserver/catalog/read"
	"github.com/goplus/rescratch/internal/source/scratch"
)

// BlobReader 由 Storage 适配器实现。必须读取指定不可变对象，恢复原始字节、
// 响应上下文取消；对象已丢失时返回 ErrArchivedObjectLost，不得转读最新 refs。
// 读取校验失败须由 Read 返回（可同时返回数据）；只有校验成功才返回 EOF。
type BlobReader interface {
	OpenBlob(context.Context, int64) (io.ReadCloser, error)
}

type FileReference = read.FileReference
type SourceReference = read.SourceReference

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
			if status, ok := s.archive.(interface {
				FileStatus(context.Context, string, string, string) (string, error)
			}); ok {
				checkCtx, checkCancel := context.WithTimeout(r.Context(), s.queryTimeout)
				state, checkErr := status.FileStatus(checkCtx, source.File.RepoID, source.File.CommitID, source.File.Path)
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
	s.sendFile(w, r, *source.File, fmt.Sprintf("%d-%s-%s", id, source.VersionID[:12], name), kind, false, "")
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
	s.sendFile(w, r, ref, name, scratch.AssetContentType(name), s.preview, name)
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
	s.sendFile(w, r, ref, fmt.Sprintf("%d-thumbnail", id), "", s.preview, "")
}

func checkFile(ref FileReference) error {
	if ref.VerificationStatus == "missing" {
		return ErrArchivedObjectLost
	}
	if (ref.BlobID <= 0 && (ref.RepoID == "" || ref.CommitID == "" || ref.Path == "")) || ref.ByteSize < 0 || ref.VerificationStatus != "verified" {
		return ErrStorageUnavailable
	}
	return nil
}

func (s *server) openFile(ctx context.Context, ref FileReference) (io.ReadCloser, error) {
	if ref.CommitID == "" {
		return s.archive.OpenBlob(ctx, ref.BlobID)
	}
	// 清单已给出内容摘要时按摘要打开，避免为定位路径再读一次提交清单。
	if ref.HashAlgorithm == "sha256" && ref.ContentHash != "" {
		if repository, ok := s.archive.(interface {
			OpenObject(context.Context, string, string) (io.ReadCloser, int64, error)
		}); ok {
			body, size, err := repository.OpenObject(ctx, ref.RepoID, ref.ContentHash)
			if err != nil {
				return nil, err
			}
			if size != ref.ByteSize {
				body.Close()
				return nil, ErrStorageUnavailable
			}
			return body, nil
		}
	}
	repository, ok := s.archive.(interface {
		OpenFile(context.Context, string, string, string) (io.ReadCloser, int64, error)
	})
	if !ok {
		return nil, ErrStorageUnavailable
	}
	body, size, err := repository.OpenFile(ctx, ref.RepoID, ref.CommitID, ref.Path)
	if err != nil {
		return nil, err
	}
	if size != ref.ByteSize {
		body.Close()
		return nil, ErrStorageUnavailable
	}
	return body, nil
}

func (s *server) sendFile(w http.ResponseWriter, r *http.Request, ref FileReference, name, kind string, preview bool, asset string) {
	if err := checkFile(ref); err != nil {
		s.readError(w, r, err)
		return
	}
	if s.archive == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	// 将整次响应的 WriteTimeout 改为空闲期限，持续有进度的下载可以超过 30 秒。
	controller := http.NewResponseController(w)
	if err := controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	timer := time.AfterFunc(s.streamIdleTimeout, cancel)
	defer timer.Stop()
	touch := func() { timer.Reset(s.streamIdleTimeout) }
	body, err := s.openFile(ctx, ref)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	if body == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	touch()
	var closeOnce sync.Once
	closeBody := func() { closeOnce.Do(func() { _ = body.Close() }) }
	defer closeBody()
	stopClose := context.AfterFunc(ctx, closeBody)
	defer stopClose()
	reader := &validatedFileReader{
		reader:    &progressReader{reader: body, ctx: ctx, touch: touch},
		remaining: ref.ByteSize,
	}
	if object, ok := body.(interface{ MarkCorrupt(context.Context) error }); ok {
		reader.markCorrupt = func() {
			markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer cancel()
			_ = object.MarkCorrupt(markCtx)
		}
	}
	if ref.ContentHash != "" {
		switch ref.HashAlgorithm {
		case "md5":
			reader.digest = md5.New()
		case "sha256":
			reader.digest = sha256.New()
		default:
			s.readError(w, r, ErrStorageUnavailable)
			return
		}
		reader.expected = ref.ContentHash
		reader.reader = io.TeeReader(reader.reader, reader.digest)
	}
	// 只预读少量字节用于签名识别，并在发送响应头前捕获首段读取失败。
	prefix := make([]byte, min(ref.ByteSize, 512))
	if _, err := io.ReadFull(reader, prefix); err != nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	if ref.ByteSize == 0 {
		if err := reader.finish(); err != nil {
			slog.Error("empty archived file failed verification", "requestId", w.Header().Get("X-Request-ID"), "error", err)
			s.readError(w, r, ErrStorageUnavailable)
			return
		}
	}
	var source io.Reader = io.MultiReader(bytes.NewReader(prefix), reader)
	disposition := "attachment"
	if kind == "" {
		kind = thumbnailContentType(prefix)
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
	writer := &progressWriter{
		writer:     w,
		controller: controller,
		timeout:    s.streamIdleTimeout,
		touch:      touch,
	}
	if _, err := io.CopyN(writer, source, ref.ByteSize); err != nil {
		// 已输出 200 后不能追加 JSON，也不能让客户端误以为短文件已完整返回。
		panic(http.ErrAbortHandler)
	}
}

// validatedFileReader 在确认末段的校验与 EOF 前不交出该段字节。
// io.ReadFull/CopyN 会忽略“读够字节时的错误”，因此不能直接读取 Storage 流。
type validatedFileReader struct {
	digest      hash.Hash
	expected    string
	reader      io.Reader
	remaining   int64
	done        bool
	markCorrupt func()
}

func (r *validatedFileReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.done {
		return 0, io.EOF
	}
	if r.remaining == 0 {
		if err := r.finish(); err != nil {
			return 0, err
		}
		return 0, io.EOF
	}
	n, err := r.reader.Read(p[:min(int64(len(p)), r.remaining)])
	if err != nil && err != io.EOF {
		return 0, err
	}
	r.remaining -= int64(n)
	if err == io.EOF {
		if r.remaining != 0 {
			return 0, io.ErrUnexpectedEOF
		}
		if err := r.checkDigest(); err != nil {
			return 0, err
		}
		r.done = true
		return n, io.EOF
	}
	if r.remaining == 0 {
		if err := r.finish(); err != nil {
			return 0, err
		}
		return n, io.EOF
	}
	return n, nil
}

func (r *validatedFileReader) finish() error {
	var extra [1]byte
	n, err := io.ReadFull(r.reader, extra[:])
	if n > 0 {
		return errors.New("archived object exceeds declared size")
	}
	if err != io.EOF {
		return err
	}
	if err := r.checkDigest(); err != nil {
		return err
	}
	r.done = true
	return nil
}

func (r *validatedFileReader) checkDigest() error {
	if r.digest != nil && hex.EncodeToString(r.digest.Sum(nil)) != r.expected {
		// Writer errors and timeouts never reach digest verification.
		if r.markCorrupt != nil {
			r.markCorrupt()
		}
		return ErrStorageUnavailable
	}
	return nil
}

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

type progressWriter struct {
	writer     io.Writer
	controller *http.ResponseController
	timeout    time.Duration
	touch      func()
}

func (w *progressWriter) Write(p []byte) (int, error) {
	if err := w.controller.SetWriteDeadline(time.Now().Add(w.timeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return 0, err
	}
	n, err := w.writer.Write(p)
	if err != nil {
		return n, err
	}
	if err := w.controller.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return n, err
	}
	if err := w.controller.SetWriteDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return n, err
	}
	if n > 0 {
		w.touch()
	}
	return n, err
}

func sourceFile(format string) (string, string) {
	return scratch.SourceFile(format)
}

func thumbnailContentType(prefix []byte) string {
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
