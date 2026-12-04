package main

import (
	"archive/zip"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/source/scratch"
)

func exportVersion(ctx context.Context, project *url.URL, id int64, rev, dir, output string, allowIncomplete, asJSON bool, out io.Writer) error {
	version, err := resolveVersion(ctx, project, id, rev)
	if err != nil {
		return err
	}
	if output == "" {
		output = filepath.Join(dir, fmt.Sprintf("%d-%s.zip", id, version.VersionID[:12]))
	}
	endpoint := project.JoinPath("versions", version.VersionID, "export")
	if allowIncomplete {
		endpoint.RawQuery = "allowIncomplete=true"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/zip")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return responseError(res)
	}

	tmp, err := os.CreateTemp(filepath.Dir(output), ".rescratch-export-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	size, err := io.Copy(tmp, res.Body)
	if err != nil {
		return err
	}
	manifest, err := verifyExport(ctx, tmp, size, version)
	if err != nil {
		return fmt.Errorf("校验 ZIP 失败: %w", err)
	}
	if len(manifest.MissingAssets) != 0 && !allowIncomplete {
		return &cliError{4, "VERSION_INCOMPLETE", "版本缺件，可用 --allow-incomplete 导出"}
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), output); err != nil {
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

func verifyExport(ctx context.Context, file io.ReaderAt, size int64, version api.ResolveRevisionResponse) (api.ExportManifest, error) {
	var manifest api.ExportManifest
	z, err := zip.NewReader(file, size)
	if err != nil {
		return manifest, err
	}
	files := make(map[string]*zip.File, len(z.File))
	for _, entry := range z.File {
		if files[entry.Name] != nil {
			return manifest, fmt.Errorf("重复条目 %q", entry.Name)
		}
		files[entry.Name] = entry
	}
	const manifestPath = "source/version.json"
	entry := files[manifestPath]
	if entry == nil {
		return manifest, fmt.Errorf("缺少 %s", manifestPath)
	}
	r, err := entry.Open()
	if err != nil {
		return manifest, err
	}
	defer r.Close()
	decoder := json.NewDecoder(r)
	if err := decoder.Decode(&manifest); err != nil {
		return manifest, err
	}
	if decoder.Decode(new(json.RawMessage)) != io.EOF {
		return manifest, fmt.Errorf("版本清单损坏")
	}
	if manifest.LayoutVersion != 1 || manifest.ProjectID != version.ProjectID || manifest.VersionID != version.VersionID || manifest.Assets == nil || manifest.MissingAssets == nil {
		return manifest, fmt.Errorf("版本清单与请求不符")
	}
	delete(files, manifestPath)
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
	source, _ := scratch.SourceFile(manifest.Format)
	if source == "project.bin" && manifest.Format != "unknown" {
		return manifest, fmt.Errorf("未知的源码格式 %q", manifest.Format)
	}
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
		if err := readZipEntry(entry, writer); err != nil {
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

func readZipEntry(entry *zip.File, dst io.Writer) error {
	src, err := entry.Open()
	if err != nil {
		return err
	}
	defer src.Close()
	_, err = io.Copy(dst, src)
	return err
}
