package web

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	pack "github.com/goplus/rescratch/internal/web/export"
	"github.com/goplus/rescratch/internal/web/query"
)

func TestMirrorPreparation(t *testing.T) {
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	name := strings.Repeat("a", 32) + ".svg"
	for _, failure := range []error{nil, query.ErrAssetNotFound, query.ErrMirrorDigest, query.ErrStorageUnavailable} {
		p := pack.Plan{Files: []pack.File{{Path: "project.json"}, {Path: name, OnDemand: true}}}
		dir, err := prepareMirrors(t.Context(), &p, func(_ context.Context, _, file string, dst io.Writer) (int64, error) {
			if file != name {
				t.Error(file)
			}
			n, _ := io.WriteString(dst, "hello")
			return int64(n), failure
		})
		if errors.Is(failure, query.ErrStorageUnavailable) {
			if !errors.Is(err, failure) || dir != "" {
				t.Fatal(dir, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if failure == nil {
			if len(p.Files) != 2 || !p.Files[1].Staged || p.Files[1].ByteSize != 5 || p.Files[1].OnDemand {
				t.Fatal(p)
			}
			f, err := openPrepared(dir, p.Files[1])
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(f)
			f.Close()
			if err != nil || string(data) != "hello" {
				t.Fatal(err)
			}
		} else {
			if len(p.Files) != 1 || len(p.Manifest.MissingAssets) != 1 || p.Manifest.MissingAssets[0].MD5Ext != name || (failure == query.ErrMirrorDigest) != (p.Manifest.MissingAssets[0].Reason == "bad_hash") {
				t.Fatal(p)
			}
		}
		os.RemoveAll(dir)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) > 0 {
		t.Fatal(entries, err)
	}
}
