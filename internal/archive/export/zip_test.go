package export

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/web"
)

func exportFixture() (Plan, map[string][]byte) {
	source := []byte("{ \n \"targets\": [] }\n")
	asset := []byte("asset bytes")
	meta := []byte(`{"id":100,"title":"archived"}`)
	hash := sha256.Sum256(source)
	md := md5.Sum(asset)
	mh := sha256.Sum256(meta)
	name := hex.EncodeToString(md[:]) + ".svg"
	return Plan{Manifest: api.ExportManifest{LayoutVersion: 1, ProjectID: 100, VersionID: hex.EncodeToString(hash[:]), Format: "scratch3_json", FirstObservedAt: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC), Assets: []string{name}, MissingAssets: []api.MissingAssetResponse{}},
		Files: []File{
			{Path: "project.json", HashAlgorithm: "sha256", ContentHash: hex.EncodeToString(hash[:]), ByteSize: int64(len(source)), RepoID: "scratch-100", SHA256: hex.EncodeToString(hash[:]), VerificationStatus: "verified"},
			{Path: name, HashAlgorithm: "md5", ContentHash: hex.EncodeToString(md[:]), ByteSize: int64(len(asset)), RepoID: "scratch-100", SHA256: fmt.Sprintf("%x", sha256.Sum256(asset)), VerificationStatus: "verified"},
			{Path: "source/project.json", HashAlgorithm: "sha256", ContentHash: hex.EncodeToString(mh[:]), ByteSize: int64(len(meta)), RepoID: "scratch-100", SHA256: hex.EncodeToString(mh[:]), VerificationStatus: "verified"},
		}}, map[string][]byte{hex.EncodeToString(hash[:]): source, fmt.Sprintf("%x", sha256.Sum256(asset)): asset, hex.EncodeToString(mh[:]): meta}
}

func TestDeterministicArchiveAndManifest(t *testing.T) {
	plan, data := exportFixture()
	a, err := Prepare(plan)
	if err != nil {
		t.Fatal(err)
	}
	var first, second bytes.Buffer
	open := func(_ context.Context, f File) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data[f.SHA256])), nil
	}
	if err := a.Write(context.Background(), &first, open); err != nil {
		t.Fatal(err)
	}
	plan.Files[0], plan.Files[2] = plan.Files[2], plan.Files[0]
	b, err := Prepare(plan)
	if err != nil {
		t.Fatal(err)
	}
	if b.ETag() != a.ETag() {
		t.Fatal("input order changed the ETag")
	}
	if err := b.Write(context.Background(), &second, open); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first.Bytes(), second.Bytes()) {
		t.Fatal("same plan must produce deterministic ZIP bytes")
	}
	z, err := zip.NewReader(bytes.NewReader(first.Bytes()), int64(first.Len()))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string][]byte{}
	last := ""
	for _, entry := range z.File {
		if entry.Name <= last || entry.Mode().Perm() != 0644 || entry.Modified.Year() != 1980 {
			t.Fatal("archive order or metadata is not fixed")
		}
		last = entry.Name
		r, e := entry.Open()
		if e != nil {
			t.Fatal(e)
		}
		payload, e := io.ReadAll(r)
		_ = r.Close()
		if e != nil {
			t.Fatal(e)
		}
		got[entry.Name] = payload
	}
	if len(got) != 4 || !bytes.Equal(got["project.json"], data[plan.Manifest.VersionID]) || !bytes.Equal(got["source/project.json"], data[plan.Files[0].SHA256]) {
		t.Fatal("ZIP did not preserve raw bytes/layout")
	}
	var manifest api.ExportManifest
	if err := json.Unmarshal(got["source/version.json"], &manifest); err != nil {
		t.Fatal(err)
	}
	if manifest.LayoutVersion != 1 || manifest.VersionID != plan.Manifest.VersionID || len(manifest.Assets) != 1 || manifest.MissingAssets == nil {
		t.Fatal("manifest fields lost")
	}
	// 物理引用变化但字节身份不变，弱 ETag 应保持稳定。
	plan.Files[0].RepoID = "other"
	c, err := Prepare(plan)
	if err != nil || c.ETag() != a.ETag() {
		t.Fatal("ETag must use content identity instead of repository location")
	}
}

func TestIncompleteRepairChangesETag(t *testing.T) {
	plan, _ := exportFixture()
	complete, err := Prepare(plan)
	if err != nil {
		t.Fatal(err)
	}
	asset := plan.Files[1]
	plan.Files = append(plan.Files[:1], plan.Files[2:]...)
	plan.Manifest.MissingAssets = []api.MissingAssetResponse{{MD5Ext: asset.Path, Reason: "missing"}}
	missing, err := Prepare(plan)
	if err != nil || !missing.Incomplete() || missing.ETag() == complete.ETag() {
		t.Fatal("repair must invalidate the old incomplete package")
	}
	plan.Manifest.MissingAssets[0].Reason = "bad_hash"
	bad, err := Prepare(plan)
	if err != nil || bad.ETag() == missing.ETag() {
		t.Fatal("missing reason participates in the manifest ETag")
	}
}

func TestUnsafeAndInconsistentPlans(t *testing.T) {
	for _, name := range []string{"/evil", "../evil", `a\b`, "source/version.json", ".git/config", "a/../x"} {
		plan, _ := exportFixture()
		plan.Files[1].Path = name
		if _, err := Prepare(plan); err == nil {
			t.Fatalf("unsafe path accepted: %s", name)
		}
	}
	for _, change := range []func(*Plan){
		func(p *Plan) { p.Files = append(p.Files, p.Files[0]) },
		func(p *Plan) { p.Files[0].ContentHash = strings.Repeat("f", 64) },
		func(p *Plan) { p.Files[0].ByteSize = -1 },
		func(p *Plan) { p.Files[1].VerificationStatus = "missing" },
		func(p *Plan) { p.Manifest.Assets = nil },
		func(p *Plan) {
			p.Manifest.MissingAssets = []api.MissingAssetResponse{{MD5Ext: p.Manifest.Assets[0], Reason: "missing"}}
		},
	} {
		plan, _ := exportFixture()
		change(&plan)
		if _, err := Prepare(plan); err == nil {
			t.Fatal("invalid plan accepted")
		}
	}
}

func TestRejectUnknownFormatAndUnboundAssetDigest(t *testing.T) {
	for _, format := range []string{"", "bad", "Scratch3", "zip"} {
		plan, _ := exportFixture()
		plan.Manifest.Format = format
		if _, err := Prepare(plan); err == nil {
			t.Fatalf("unsupported format accepted: %q", format)
		}
	}
	plan, data := exportFixture()
	digest := sha256.Sum256(data[plan.Files[1].SHA256])
	plan.Files[1].HashAlgorithm = "sha256"
	plan.Files[1].ContentHash = hex.EncodeToString(digest[:])
	if _, err := Prepare(plan); err == nil {
		t.Fatal("SHA-256 cannot replace the md5ext identity check")
	}
	plan, _ = exportFixture()
	plan.Files[1].ContentHash = strings.Repeat("0", 32)
	if _, err := Prepare(plan); err == nil {
		t.Fatal("asset digest must match its filename")
	}
	plan, _ = exportFixture()
	plan.Files[2].ByteSize = MaxMetadataBytes + 1
	if _, err := Prepare(plan); err == nil {
		t.Fatal("metadata preflight must have a bounded size")
	}
}

func TestMetadataRedactionBeforeWritingEntry(t *testing.T) {
	for _, tc := range []struct {
		name, metadata string
		valid          bool
	}{
		{"safe", ` {"id":100,"description":"project_token is a field name"} `, true},
		{"safe nested", `{"targets":[{"name":"sprite"}],"zero":0}`, true},
		{"too deeply nested", `{"a":` + strings.Repeat("[", maxMetadataDepth) + `0` + strings.Repeat("]", maxMetadataDepth) + `}`, false},
		{"literal key", `{"id":100,"project_token":"secret"}`, false},
		{"escaped key", `{"project_\u0074oken":"secret"}`, false},
		{"nested key", `{"nested":[{"project_token":"secret"}]}`, false},
		{"key across read boundary", `{"pad":"` + strings.Repeat("x", (32<<10)-16) + `","project_token":"secret"}`, false},
		{"malformed", `{"id":`, false},
		{"two objects", `{} {}`, false},
		{"non object", `[]`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, data := exportFixture()
			payload := []byte(tc.metadata)

			digest := sha256.Sum256(payload)
			plan.Files[2].ByteSize = int64(len(payload))
			plan.Files[2].ContentHash = hex.EncodeToString(digest[:])
			plan.Files[2].SHA256 = plan.Files[2].ContentHash
			data[plan.Files[2].SHA256] = payload
			a, err := Prepare(plan)
			if err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			err = a.Write(context.Background(), &out, func(_ context.Context, f File) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(data[f.SHA256])), nil
			})
			if tc.valid {
				if err != nil {
					t.Fatal(err)
				}
				z, e := zip.NewReader(bytes.NewReader(out.Bytes()), int64(out.Len()))
				if e != nil {
					t.Fatal(e)
				}
				for _, entry := range z.File {
					if entry.Name == "source/project.json" {
						r, e := entry.Open()
						if e != nil {
							t.Fatal(e)
						}
						body, e := io.ReadAll(r)
						_ = r.Close()
						if e != nil || !bytes.Equal(body, payload) {
							t.Fatal("metadata bytes changed")
						}
						return
					}
				}
				t.Fatal("metadata entry missing")
			}
			if err == nil {
				t.Fatal("unsafe metadata generated a complete archive")
			}
			if bytes.Contains(out.Bytes(), []byte("source/project.json")) {
				t.Fatal("metadata ZIP entry was written before preflight")
			}
			if _, e := zip.NewReader(bytes.NewReader(out.Bytes()), int64(out.Len())); e == nil {
				t.Fatal("unsafe metadata completed the ZIP")
			}
		})
	}
}

type errorReader struct{ body []byte }

type failingArchiveWriter struct{ err error }

func (w failingArchiveWriter) Write([]byte) (int, error) { return 0, w.err }

func TestArchiveReportsFinalFlushFailure(t *testing.T) {
	plan, data := exportFixture()
	a, err := Prepare(plan)
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("download write failed")
	err = a.Write(t.Context(), failingArchiveWriter{err: failure}, func(_ context.Context, f File) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data[f.SHA256])), nil
	})
	if !errors.Is(err, failure) {
		t.Fatalf("buffered output swallowed the final write failure: %v", err)
	}
}

func (r *errorReader) Read(p []byte) (int, error) {
	n := copy(p, r.body)
	r.body = r.body[n:]
	return n, errors.New("checksum failed")
}

func TestFailureLeavesNoCompleteZIP(t *testing.T) {
	for _, kind := range []string{"lost", "bad hash", "short", "long", "data with error", "cancelled"} {
		t.Run(kind, func(t *testing.T) {
			plan, data := exportFixture()
			a, err := Prepare(plan)
			if err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if kind == "cancelled" {
				cancel()
			}
			err = a.Write(ctx, &out, func(_ context.Context, f File) (io.ReadCloser, error) {
				payload := data[f.SHA256]
				switch kind {
				case "lost":
					return nil, errors.New("lost")
				case "bad hash":
					payload = bytes.Repeat([]byte("x"), len(payload))
				case "short":
					payload = payload[:len(payload)-1]
				case "long":
					payload = append(append([]byte{}, payload...), 0)
				case "data with error":
					return io.NopCloser(&errorReader{body: payload}), nil
				}
				return io.NopCloser(bytes.NewReader(payload)), nil
			})
			if err == nil {
				t.Fatal("failed object returned a successful archive")
			}
			if _, e := zip.NewReader(bytes.NewReader(out.Bytes()), int64(out.Len())); e == nil {
				t.Fatal("failure wrote a valid ZIP end record")
			}
		})
	}
}

func TestSourceFormatLayouts(t *testing.T) {
	for _, tc := range []struct{ format, path string }{
		{"scratch3_json", "project.json"}, {"scratch2_json", "project.json"}, {"sb2_zip", "project.sb2"},
		{"scratch1_binary", "project.sb"}, {"unknown", "project.bin"},
	} {
		t.Run(tc.format, func(t *testing.T) {
			plan, data := exportFixture()
			plan.Manifest.Format = tc.format
			plan.Manifest.Assets = nil
			plan.Manifest.MissingAssets = nil
			plan.Files = plan.Files[:1]
			plan.Files[0].Path = tc.path
			a, err := Prepare(plan)
			if err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			if err := a.Write(context.Background(), &out, func(_ context.Context, f File) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(data[f.SHA256])), nil
			}); err != nil {
				t.Fatal(err)
			}
			z, err := zip.NewReader(bytes.NewReader(out.Bytes()), int64(out.Len()))
			if err != nil {
				t.Fatal(err)
			}
			if len(z.File) != 2 || z.File[0].Name != tc.path || z.File[1].Name != "source/version.json" {
				t.Fatal("source format layout mismatch")
			}
		})
	}
}
