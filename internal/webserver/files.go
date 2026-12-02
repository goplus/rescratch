package webserver

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"mime"
	"net/http"
	"path"
	"strings"

	api "github.com/goplus/rescratch/api/web"
)

// BlobReader 由 Storage 适配器实现。必须读取指定不可变对象，恢复原始字节、
// 响应上下文取消；对象已丢失时返回 ErrArchivedObjectLost，不得转读最新 refs。
type BlobReader interface {
	OpenBlob(context.Context, int64) (io.ReadCloser, error)
}

// FileReference 是一次业务读视图固定的对象引用，不包含 Kodo key 或临时 URL。
type FileReference struct {
	BlobID             int64  `json:"blobId"`
	ByteSize           int64  `json:"byteSize"`
	VerificationStatus string `json:"verificationStatus"`
}

// VersionSnapshot 在同一读视图中固定源码、素材与缺件，读取正文时不再查当前状态。
type VersionSnapshot struct {
	Detail api.ProjectVersionDetailResponse `json:"detail"`
	Source *FileReference                   `json:"source"`
	Files  map[string]FileReference         `json:"files"`
}

func (s *server) rawFile(w http.ResponseWriter, r *http.Request) {
	id, prefix, ok := s.versionRequest(w, r)
	if !ok {
		return
	}
	if s.history == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	snapshot, err := s.history.GetVersion(r.Context(), id, prefix)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	if snapshot.Source == nil || snapshot.Source.ByteSize != snapshot.Detail.Version.ByteSize || len(snapshot.Detail.Version.VersionID) != 64 || !versionPattern.MatchString(snapshot.Detail.Version.VersionID) {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	if err := checkFile(*snapshot.Source); err != nil {
		s.readError(w, r, err)
		return
	}
	etag := `"` + snapshot.Detail.Version.VersionID + `"`
	w.Header().Set("ETag", etag)
	if matchesETag(r.Header.Values("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	name, kind := sourceFile(snapshot.Detail.Version.Format)
	s.sendFile(w, r, *snapshot.Source, fmt.Sprintf("%d-%s-%s", id, snapshot.Detail.Version.VersionID[:12], name), kind, false, "")
}

func (s *server) assetFile(w http.ResponseWriter, r *http.Request) {
	id, prefix, ok := s.versionRequest(w, r)
	if !ok {
		return
	}
	name := r.PathValue("md5ext")
	if !assetPattern.MatchString(name) {
		writeError(w, r, 400, "INVALID_ARGUMENT", "invalid asset filename")
		return
	}
	if s.history == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	snapshot, err := s.history.GetVersion(r.Context(), id, prefix)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	available := false
	for _, asset := range snapshot.Detail.Assets {
		if asset.MD5Ext == name && asset.Status == "ok" {
			available = true
			break
		}
	}
	if !available {
		s.readError(w, r, ErrAssetNotFound)
		return
	}
	ref, ok := snapshot.Files[name]
	if !ok {
		s.readError(w, r, ErrArchivedObjectLost)
		return
	}
	s.sendFile(w, r, ref, name, assetContentType(name), s.preview, name)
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
	ref, err := s.history.GetThumbnail(r.Context(), id, historyID)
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
	if ref.BlobID <= 0 || ref.ByteSize < 0 || ref.VerificationStatus != "verified" {
		return ErrStorageUnavailable
	}
	return nil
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
	body, err := s.archive.OpenBlob(r.Context(), ref.BlobID)
	if err != nil {
		s.readError(w, r, err)
		return
	}
	if body == nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	defer body.Close()
	// 只预读少量字节用于签名识别，并在发送响应头前捕获首段读取失败。
	prefix := make([]byte, min(ref.ByteSize, 512))
	if _, err := io.ReadFull(body, prefix); err != nil {
		s.readError(w, r, ErrStorageUnavailable)
		return
	}
	var source io.Reader = io.MultiReader(bytes.NewReader(prefix), body)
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
	w.Header().Set("Content-Disposition", mime.FormatMediaType(disposition, map[string]string{"filename": name}))
	w.Header().Set("Content-Length", fmt.Sprint(ref.ByteSize))
	if path.Ext(asset) == ".svg" {
		w.Header().Set("Content-Security-Policy", "sandbox; default-src 'none'")
	}
	w.WriteHeader(http.StatusOK)
	if _, err := io.CopyN(w, source, ref.ByteSize); err != nil {
		// 已输出 200 后不能追加 JSON，也不能让客户端误以为短文件已完整返回。
		panic(http.ErrAbortHandler)
	}
}

func sourceFile(format string) (string, string) {
	switch format {
	case "scratch3_json", "scratch2_json":
		return "project.json", "application/json"
	case "sb2_zip":
		return "project.sb2", "application/zip"
	case "scratch1_binary":
		return "project.sb", "application/octet-stream"
	default:
		return "project.bin", "application/octet-stream"
	}
}

func assetContentType(name string) string {
	switch path.Ext(name) {
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".gif":
		return "image/gif"
	case ".webp":
		return "image/webp"
	case ".svg":
		return "image/svg+xml"
	case ".wav":
		return "audio/wav"
	case ".mp3":
		return "audio/mpeg"
	default:
		return "application/octet-stream"
	}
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
	if kind == "audio/wave" {
		kind = "audio/wav"
	}
	if assetContentType(name) == kind {
		return kind
	}
	return "application/octet-stream"
}

func matchesETag(values []string, etag string) bool {
	for _, value := range values {
		for _, tag := range strings.Split(value, ",") {
			tag = strings.TrimSpace(tag)
			if tag == "*" || strings.TrimPrefix(tag, "W/") == etag {
				return true
			}
		}
	}
	return false
}

func validSVG(data []byte) bool {
	d := xml.NewDecoder(bytes.NewReader(data))
	depth := 0
	root := false
	for {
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
			if t.Target != "xml" {
				return false
			}
		}
	}
}
