package export

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/goplus/rescratch/internal/source/scratch"
)

func TestNativeExport(t *testing.T) {
	for _, format := range []string{"scratch3_json", "scratch2_json", "sb2_zip", "scratch1_binary"} {
		t.Run(format, func(t *testing.T) {
			plan, data := exportFixture()
			name := plan.Manifest.Assets[0]
			asset := data[plan.Files[1].SHA256]
			source := []byte(fmt.Sprintf(`{ "targets": [{"costumes":[{"md5ext":%q}]}] }`, name))
			expected := name
			switch format {
			case "scratch2_json":
				source = []byte(fmt.Sprintf(`{"objName":"Stage","costumes":[{"baseLayerMD5":%q}]}`, name))
				expected = "0.svg"
			case "sb2_zip", "scratch1_binary":
				source = []byte("ScratchV02fixture")
				if format == "sb2_zip" {
					var err error
					source, err = os.ReadFile("../../../testdata/m1/scratch/project.sb2")
					if err != nil {
						t.Fatal(err)
					}
				}
				plan.Manifest.Assets = nil
				plan.Files = plan.Files[:1]
			}
			plan.Manifest.Format = format
			id := fmt.Sprintf("%x", sha256.Sum256(source))
			plan.Manifest.VersionID = id
			data[id] = source
			f := &plan.Files[0]
			f.Path = scratch.SourcePath(format)
			f.ContentHash = id
			f.SHA256 = id
			f.ByteSize = int64(len(source))
			a, err := Prepare(plan)
			if err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			open := func(_ context.Context, f File) (io.ReadCloser, error) {
				if f.Path == "source/project.json" {
					t.Fatal("read archive metadata")
				}
				return io.NopCloser(bytes.NewReader(data[f.SHA256])), nil
			}
			if err := a.WriteScratch(t.Context(), &out, open); err != nil {
				t.Fatal(err)
			}
			if f.Path != "project.json" {
				if !bytes.Equal(out.Bytes(), source) {
					t.Fatal("changed original")
				}
				return
			}
			z, err := zip.NewReader(bytes.NewReader(out.Bytes()), int64(out.Len()))
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range z.File {
				if entry.Mode() != 0644 || !entry.Modified.Equal(time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC)) {
					t.Fatalf("%s: invalid mode or timestamp: %v %v", entry.Name, entry.Mode(), entry.Modified)
				}
			}
			got, err := io.ReadAll(mustOpen(t, z, expected))
			if err != nil || !bytes.Equal(got, asset) || len(z.File) != 2 {
				t.Fatalf("wrong assets %v %v", z.File, err)
			}
			project, err := io.ReadAll(mustOpen(t, z, "project.json"))
			if err != nil {
				t.Fatal(err)
			}
			if format == "scratch2_json" && (!bytes.Contains(project, []byte(`"baseLayerID":0`)) || !bytes.Contains(project, []byte(`"baseLayerMD5":"0.svg"`))) {
				t.Fatalf("SB2 does not reference the numbered asset: %s", project)
			}
			if format == "scratch3_json" && !bytes.Equal(project, source) {
				t.Fatalf("wrong project %s", project)
			}
			data[plan.Files[1].SHA256] = []byte("wrong bytes")
			out.Reset()
			if err := a.WriteScratch(t.Context(), &out, open); err == nil {
				t.Fatal("accepted corrupt asset")
			}
			if _, err := zip.NewReader(bytes.NewReader(out.Bytes()), int64(out.Len())); err == nil {
				t.Fatal("completed corrupt package")
			}
		})
	}
}

func mustOpen(t *testing.T, z *zip.Reader, name string) io.Reader {
	t.Helper()
	f, err := z.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	return f
}
