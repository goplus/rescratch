// Package export 固定消费侧导出清单并生成 ZIP，不查询业务库或对象存储。
package export

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"hash"
	"io"
	"regexp"
	"sort"
	"time"

	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/source/scratch"
)

var (
	hex256 = regexp.MustCompile(`^[0-9a-f]{64}$`)
	hex128 = regexp.MustCompile(`^[0-9a-f]{32}$`)
)

// MaxMetadataBytes 限制公开元数据的内存预检大小，源码与素材仍流式读取。
const MaxMetadataBytes = 8 << 20

// File 固定包内路径、内容身份及本地对象引用；不输出到客户端。
type File struct {
	RepoID, CommitID   string `json:"-"`
	Path               string `json:"path"`
	HashAlgorithm      string `json:"hashAlgorithm"`
	ContentHash        string `json:"contentHash"`
	ByteSize           int64  `json:"byteSize"`
	BlobID             int64  `json:"blobId"`
	VerificationStatus string `json:"verificationStatus"`
}

// Plan 必须来自同一数据库读视图；准备完成后不再解析当前版本。
type Plan struct {
	Manifest api.ExportManifest `json:"manifest"`
	Files    []File             `json:"files"`
}

// Archive 的清单和摘要在准备时固定，外部后续补件只影响下一次导出。
type Archive struct {
	files      []File
	manifest   []byte
	etag       string
	incomplete bool
}

// Prepare 校验并排序清单；只依赖可信元信息，不打开文件正文。
func Prepare(plan Plan) (*Archive, error) {
	m := plan.Manifest
	if m.LayoutVersion != 1 || m.ProjectID <= 0 || !hex256.MatchString(m.VersionID) || m.FirstObservedAt.IsZero() {
		return nil, errors.New("invalid export manifest")
	}
	if !SupportsFormat(m.Format) {
		return nil, errors.New("unsupported project format")
	}
	m.FirstObservedAt = m.FirstObservedAt.UTC()
	m.Assets = append([]string{}, m.Assets...)
	m.MissingAssets = append([]api.MissingAssetResponse{}, m.MissingAssets...)
	sort.Strings(m.Assets)
	sort.Slice(m.MissingAssets, func(i, j int) bool { return m.MissingAssets[i].MD5Ext < m.MissingAssets[j].MD5Ext })
	assets := map[string]bool{}
	missing := map[string]bool{}
	for _, name := range m.Assets {
		if !scratch.ValidMD5Ext(name) || assets[name] {
			return nil, errors.New("invalid asset list")
		}
		assets[name] = true
	}
	for _, item := range m.MissingAssets {
		if !assets[item.MD5Ext] || missing[item.MD5Ext] || (item.Reason != "missing" && item.Reason != "bad_hash" && item.Reason != "lost") {
			return nil, errors.New("invalid missing asset list")
		}
		missing[item.MD5Ext] = true
	}
	files := append([]File{}, plan.Files...)
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
	seen := map[string]bool{}
	source := SourcePath(m.Format)
	for _, f := range files {
		if seen[f.Path] || (f.BlobID <= 0 && (f.RepoID == "" || f.CommitID == "")) || f.ByteSize < 0 || f.VerificationStatus != "verified" {
			return nil, errors.New("unavailable or duplicate export file")
		}
		seen[f.Path] = true
		switch f.HashAlgorithm {
		case "sha256":
			if !hex256.MatchString(f.ContentHash) {
				return nil, errors.New("invalid file digest")
			}
		case "md5":
			if !hex128.MatchString(f.ContentHash) {
				return nil, errors.New("invalid file digest")
			}
		default:
			return nil, errors.New("unsupported digest algorithm")
		}
		if f.Path == source {
			if f.HashAlgorithm != "sha256" || f.ContentHash != m.VersionID {
				return nil, errors.New("source identity mismatch")
			}
		} else if f.Path == "source/project.json" {
			if f.HashAlgorithm != "sha256" || f.ByteSize > MaxMetadataBytes {
				return nil, errors.New("metadata identity mismatch")
			}
		} else if !assets[f.Path] || missing[f.Path] {
			return nil, errors.New("unexpected export path")
		} else if f.HashAlgorithm != "md5" || f.ContentHash != f.Path[:32] {
			return nil, errors.New("asset identity mismatch")
		}
	}
	if !seen[source] {
		return nil, errors.New("source file unavailable")
	}
	for name := range assets {
		if !missing[name] && !seen[name] {
			return nil, errors.New("asset file unavailable")
		}
	}
	manifest, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	type identity struct {
		Path          string `json:"path"`
		HashAlgorithm string `json:"hashAlgorithm"`
		ContentHash   string `json:"contentHash"`
	}
	input := struct {
		LayoutVersion int                `json:"layoutVersion"`
		Files         []identity         `json:"files"`
		Manifest      api.ExportManifest `json:"manifest"`
	}{LayoutVersion: 1, Manifest: m, Files: make([]identity, 0, len(files))}
	for _, f := range files {
		input.Files = append(input.Files, identity{Path: f.Path, HashAlgorithm: f.HashAlgorithm, ContentHash: f.ContentHash})
	}
	digestInput, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(digestInput)
	return &Archive{files: files, manifest: manifest, etag: `W/"` + hex.EncodeToString(digest[:]) + `"`, incomplete: len(missing) > 0}, nil
}

// SupportsFormat reports whether the format is valid in an export manifest.
func SupportsFormat(format string) bool {
	switch format {
	case "scratch3_json", "scratch2_json", "sb2_zip", "scratch1_binary", "unknown":
		return true
	}
	return false
}

func SourcePath(format string) string {
	name, _ := scratch.SourceFile(format)
	return name
}

func (a *Archive) ETag() string     { return a.etag }
func (a *Archive) Incomplete() bool { return a.incomplete }

// Write 逐文件读取并验证摘要、长度；任何错误都不写 ZIP 中央目录，避免伪成功。
func (a *Archive) Write(ctx context.Context, out io.Writer, open func(context.Context, File) (io.ReadCloser, error)) error {
	buffered := bufio.NewWriterSize(out, 32<<10)
	z := zip.NewWriter(buffered)
	buf := make([]byte, 32<<10)
	// 生成的版本说明也参与按路径排序。
	entries := append([]File{}, a.files...)
	entries = append(entries, File{Path: "source/version.json"})
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	for _, file := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		var body io.ReadCloser
		if file.Path != "source/version.json" {
			var err error
			body, err = open(ctx, file)
			if err != nil {
				return err
			}
			if body == nil {
				return errors.New("nil object stream")
			}
		}
		// 公开元数据在写入 ZIP 前完成摘要、JSON 和敏感键检查，避免失败包泄露字节。
		var metadata []byte
		if file.Path == "source/project.json" {
			checked := bytes.NewBuffer(make([]byte, 0, int(file.ByteSize)))
			err := writeObject(ctx, checked, body, file, buf)
			closeErr := body.Close()
			if err != nil {
				return err
			}
			if closeErr != nil {
				return closeErr
			}
			metadata = checked.Bytes()
			if err := validateMetadata(metadata); err != nil {
				return err
			}
			body = nil
		}
		header := &zip.FileHeader{Name: file.Path, Method: zip.Deflate}
		header.SetModTime(time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC))
		header.SetMode(0644)
		entry, err := z.CreateHeader(header)
		if err != nil {
			if body != nil {
				_ = body.Close()
			}
			return err
		}
		if metadata != nil {
			if _, err := entry.Write(metadata); err != nil {
				return err
			}
			continue
		}
		if body == nil {
			if _, err := entry.Write(a.manifest); err != nil {
				return err
			}
			continue
		}
		err = writeObject(ctx, entry, body, file, buf)
		closeErr := body.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	if err := z.Close(); err != nil {
		return err
	}
	return buffered.Flush()
}

func writeObject(ctx context.Context, out io.Writer, body io.Reader, file File, buf []byte) error {
	var digest hash.Hash
	if file.HashAlgorithm == "md5" {
		digest = md5.New()
	} else {
		digest = sha256.New()
	}
	var size int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := body.Read(buf)
		if err != nil && err != io.EOF {
			return err
		}
		if int64(n) > file.ByteSize-size {
			return errors.New("object exceeds declared length")
		}
		if n > 0 {
			size += int64(n)
			_, _ = digest.Write(buf[:n])
			if _, writeErr := out.Write(buf[:n]); writeErr != nil {
				return writeErr
			}
		}
		if err == io.EOF {
			break
		}
	}
	if size != file.ByteSize || hex.EncodeToString(digest.Sum(nil)) != file.ContentHash {
		return errors.New("object integrity verification failed")
	}
	return nil
}
