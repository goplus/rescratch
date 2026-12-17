package export

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/goplus/rescratch/internal/source/scratch"
)

// ScratchETag 区分原件与重打包结果。编号规则或 ZIP 头变化时须更新对应版本。
func (a *Archive) ScratchETag() string {
	prefix := "scratch-v1:"
	if a.format == "scratch2_json" || a.format == "scratch3_json" {
		prefix = "scratch-v3:"
	}
	return fmt.Sprintf(`W/"%x"`, sha256.Sum256([]byte(prefix+a.etag)))
}

// WriteScratch 将完整归档按原始 Scratch 格式写出，不包含归档元数据。
func (a *Archive) WriteScratch(ctx context.Context, out io.Writer, open func(context.Context, File) (io.ReadCloser, error)) error {
	if a.incomplete || scratch.NativeExtension(a.format) == "" {
		return scratch.ErrInvalidProject
	}
	var source File
	assets := make(map[string]bool)
	for _, f := range a.files {
		switch f.Path {
		case scratch.SourcePath(a.format):
			source = f
		case "source/project.json":
			continue
		default:
			assets[f.Path] = true
		}
	}
	buf := make([]byte, 32<<10)
	copyFile := func(dst io.Writer, f File) error {
		body, err := open(ctx, f)
		if err != nil {
			return err
		}
		if body == nil {
			return errors.New("nil object stream")
		}
		err = writeObject(ctx, dst, body, f, buf)
		closeErr := body.Close()
		if err != nil {
			return err
		}
		return closeErr
	}
	// SB2 和 Scratch 1 原件按整文件 SHA-256 校验，必须保留原始字节。
	if source.Path != "project.json" {
		return copyFile(out, source)
	}
	if source.ByteSize > scratch.MaxNativeJSONBytes {
		return scratch.ErrInvalidProject
	}
	var data bytes.Buffer
	if err := copyFile(&data, source); err != nil {
		return err
	}
	project := data.Bytes()
	var names map[string]string
	if a.format == "scratch2_json" {
		var err error
		project, names, err = scratch.RestoreSB2(project)
		if err != nil {
			return err
		}
	} else {
		var doc struct {
			Targets []scratch.SB3Target `json:"targets"`
		}
		if json.Unmarshal(project, &doc) != nil || doc.Targets == nil {
			return scratch.ErrInvalidProject
		}
		names = make(map[string]string)
		for _, name := range scratch.SB3AssetNames(doc.Targets) {
			names[name] = name
		}
	}
	if len(names) != len(assets) {
		return scratch.ErrInvalidProject
	}
	for name := range names {
		if !assets[name] {
			return scratch.ErrInvalidProject
		}
	}
	buffered := bufio.NewWriterSize(out, 32<<10)
	z := zip.NewWriter(buffered)
	entry, err := createZipEntry(z, "project.json")
	if err != nil {
		return err
	}
	if _, err = entry.Write(project); err != nil {
		return err
	}
	for _, f := range a.files {
		name, ok := names[f.Path]
		if !ok {
			continue
		}
		entry, err := createZipEntry(z, name)
		if err != nil {
			return err
		}
		if err := copyFile(entry, f); err != nil {
			return err
		}
	}
	if err := z.Close(); err != nil {
		return err
	}
	return buffered.Flush()
}
