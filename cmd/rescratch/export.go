package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"

	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/export"
	"github.com/goplus/rescratch/internal/source/scratch"
)

const (
	exportManifestPath     = "source/version.json"
	maxExportManifestBytes = 8 << 20
)

func exportVersion(ctx context.Context, project *url.URL, id int64, rev, dir, output string, allowIncomplete, asJSON bool, maxBytes, maxUnpackedBytes int64, out io.Writer) error {
	version, err := resolveVersion(ctx, project, id, rev)
	if err != nil {
		return err
	}
	if output == "" {
		output = filepath.Join(dir, fmt.Sprintf("%d-%s.zip", id, version.VersionID[:12]))
	}
	endpoint := project.JoinPath("versions", version.VersionID, "export")
	query := url.Values{}
	if rev != "" {
		query.Set("historyId", strconv.FormatInt(version.HistoryID, 10))
	}
	if allowIncomplete {
		query.Set("allowIncomplete", "true")
	}
	endpoint.RawQuery = query.Encode()
	tmp, err := stageOutput(output)
	if err != nil {
		return err
	}
	defer tmp.discard()
	size, err := downloadTo(ctx, endpoint, "application/zip", tmp, maxBytes, downloadIdle)
	if err != nil {
		return err
	}
	manifest, err := verifyExport(ctx, tmp, size, version, maxUnpackedBytes)
	if err != nil {
		return fmt.Errorf("校验 ZIP 失败: %w", err)
	}
	if len(manifest.MissingAssets) != 0 && !allowIncomplete {
		return &cliError{4, "VERSION_INCOMPLETE", "版本缺件，可用 --allow-incomplete 导出"}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := tmp.publish(ctx, output); err != nil {
		return err
	}
	if asJSON {
		return json.NewEncoder(out).Encode(struct {
			api.ResolveRevisionResponse
			Path              string                     `json:"path"`
			ByteSize          int64                      `json:"byteSize"`
			MissingAssetCount int                        `json:"missingAssetCount"`
			MissingAssets     []api.MissingAssetResponse `json:"missingAssets"`
		}{version, output, size, len(manifest.MissingAssets), manifest.MissingAssets})
	}
	_, err = fmt.Fprintf(out, "%s（缺件 %d）\n", output, len(manifest.MissingAssets))
	return err
}

func indexExportFiles(ctx context.Context, entries []*zip.File, maxUnpackedBytes int64) (map[string]*zip.File, error) {
	files := make(map[string]*zip.File, len(entries))
	remaining := uint64(maxUnpackedBytes)
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if entry.Name == exportManifestPath && entry.UncompressedSize64 > maxExportManifestBytes {
			return nil, fmt.Errorf("%s 解压后超过 %d 字节", exportManifestPath, maxExportManifestBytes)
		}
		if entry.UncompressedSize64 > remaining {
			return nil, fmt.Errorf("ZIP 解压总量超过 --max-unpacked-bytes 限制（%d 字节）", maxUnpackedBytes)
		}
		remaining -= entry.UncompressedSize64
		if files[entry.Name] != nil {
			return nil, fmt.Errorf("重复条目 %q", entry.Name)
		}
		files[entry.Name] = entry
	}
	return files, nil
}

func verifyExport(ctx context.Context, file io.ReaderAt, size int64, version api.ResolveRevisionResponse, maxUnpackedBytes int64) (api.ExportManifest, error) {
	var manifest api.ExportManifest
	z, err := zip.NewReader(file, size)
	if err != nil {
		return manifest, err
	}
	files, err := indexExportFiles(ctx, z.File, maxUnpackedBytes)
	if err != nil {
		return manifest, err
	}
	entry := files[exportManifestPath]
	if entry == nil {
		return manifest, fmt.Errorf("缺少 %s", exportManifestPath)
	}
	var data bytes.Buffer
	if err := readZipEntry(ctx, entry, &data); err != nil {
		return manifest, err
	}
	if err := json.Unmarshal(data.Bytes(), &manifest); err != nil {
		return manifest, err
	}
	if manifest.LayoutVersion != 1 || manifest.ProjectID != version.ProjectID || manifest.VersionID != version.VersionID || manifest.Assets == nil || manifest.MissingAssets == nil {
		return manifest, fmt.Errorf("版本清单与请求不符")
	}
	delete(files, exportManifestPath)
	available := make(map[string]bool, len(manifest.Assets))
	for _, name := range manifest.Assets {
		if !scratch.ValidMD5Ext(name) || available[name] {
			return manifest, fmt.Errorf("素材清单无效: %q", name)
		}
		available[name] = true
	}
	for _, m := range manifest.MissingAssets {
		if !available[m.MD5Ext] || (m.Reason != "missing" && m.Reason != "lost" && m.Reason != "bad_hash") {
			return manifest, fmt.Errorf("缺件清单无效: %q", m.MD5Ext)
		}
		delete(available, m.MD5Ext)
	}
	if !export.SupportsFormat(manifest.Format) {
		return manifest, fmt.Errorf("未知的源码格式 %q", manifest.Format)
	}
	source := export.SourcePath(manifest.Format)
	if files[source] == nil {
		return manifest, fmt.Errorf("缺少源码 %q", source)
	}
	for name, entry := range files {
		if err := ctx.Err(); err != nil {
			return manifest, err
		}
		var digest hash.Hash
		want := ""
		switch {
		case name == source:
			digest, want = sha256.New(), version.VersionID
		case available[name]:
			digest = md5.New()
			want, _, _ = strings.Cut(name, ".")
			delete(available, name)
		case name == "source/project.json": // Optional archived project metadata; consume it to check CRC.
		default:
			return manifest, fmt.Errorf("清单外的条目 %q", name)
		}
		writer := io.Discard
		if digest != nil {
			writer = digest
		}
		if err := readZipEntry(ctx, entry, writer); err != nil {
			return manifest, err
		}
		if digest != nil && hex.EncodeToString(digest.Sum(nil)) != want {
			return manifest, fmt.Errorf("%s 摘要不符", name)
		}
	}
	if len(available) != 0 {
		return manifest, fmt.Errorf("ZIP 缺少 %d 个应有素材", len(available))
	}
	return manifest, nil
}

type zipEntryReader struct {
	ctx context.Context
	src io.Reader
}

func (r zipEntryReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.src.Read(p[:min(len(p), 32<<10)])
}

func readZipEntry(ctx context.Context, entry *zip.File, dst io.Writer) error {
	src, err := entry.Open()
	if err != nil {
		return err
	}
	defer src.Close()
	// Reading through EOF lets archive/zip enforce the declared size and verify the CRC.
	_, err = io.Copy(dst, zipEntryReader{ctx, src})
	return err
}
