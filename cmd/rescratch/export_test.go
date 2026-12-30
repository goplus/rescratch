package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/source/scratch"
)

func TestExportCommand(t *testing.T) {
	source, asset := "original project", "available asset"
	version := fmt.Sprintf("%x", sha256.Sum256([]byte(source)))
	name := fmt.Sprintf("%x.svg", md5.Sum([]byte(asset)))
	missing := strings.Repeat("d", 32) + ".wav"
	for _, mode := range []string{"complete", "partial", "refused", "unexpected-partial", "interrupted", "truncated", "crc", "wrong-version", "wrong-source", "absent-asset", "extra", "duplicate", "bad-manifest", "unpacked-limit"} {
		t.Run(mode, func(t *testing.T) {
			m := api.ExportManifest{LayoutVersion: 1, ProjectID: 100, VersionID: version, Format: "scratch3_json", Assets: []string{name}, MissingAssets: []api.MissingAssetResponse{}}
			if mode == "partial" || mode == "unexpected-partial" {
				m.Assets = append(m.Assets, missing)
				m.MissingAssets = append(m.MissingAssets, api.MissingAssetResponse{MD5Ext: missing, Reason: "missing"})
			}
			if mode == "wrong-version" {
				m.ProjectID++
			}
			var buf bytes.Buffer
			z := zip.NewWriter(&buf)
			unpackedBytes := 0
			method := uint16(zip.Deflate)
			if mode == "crc" {
				method = zip.Store
			}
			add := func(path, body string) {
				unpackedBytes += len(body)
				w, err := z.CreateHeader(&zip.FileHeader{Name: path, Method: method})
				if err != nil {
					t.Fatal(err)
				}
				if _, err = w.Write([]byte(body)); err != nil {
					t.Fatal(err)
				}
			}
			data, _ := json.Marshal(m)
			if mode == "bad-manifest" {
				data = []byte("{")
			}
			add("source/version.json", string(data))
			if mode == "wrong-source" {
				add("project.json", "other")
			} else {
				add("project.json", source)
			}
			if mode != "absent-asset" {
				add(name, asset)
			}
			add("source/project.json", "{}")
			if mode == "extra" {
				add("extra.txt", "unknown")
			}
			if mode == "duplicate" {
				add(name, asset)
			}
			if err := z.Close(); err != nil {
				t.Fatal(err)
			}
			body := buf.Bytes()
			if mode == "truncated" {
				body = body[:len(body)-20]
			}
			if mode == "crc" {
				body = bytes.Replace(body, []byte(asset), []byte("incorrect asset"), 1)
			}
			var requests []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests = append(requests, r.URL.RequestURI())
				switch r.URL.Path {
				case "/api/v1/projects/100/resolve":
					fmt.Fprintf(w, `{"projectId":100,"historyId":2,"versionId":%q}`, version)
				case "/api/v1/projects/100/versions/" + version + "/export":
					if mode == "refused" {
						w.WriteHeader(409)
						fmt.Fprint(w, `{"code":"VERSION_INCOMPLETE"}`)
						return
					}
					w.Header().Set("Content-Type", "application/zip")
					if mode == "interrupted" {
						w.Header().Set("Content-Length", fmt.Sprint(len(body)))
						w.Write(body[:len(body)/2])
						return
					}
					w.Write(body)
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			dir := t.TempDir()
			target := filepath.Join(dir, "existing.zip")
			args := []string{"export", "100~1", "--api-url", server.URL}
			if mode == "complete" {
				args = append(args, dir, "--max-unpacked-bytes", strconv.Itoa(unpackedBytes), "--max-bytes", strconv.Itoa(len(body)))
				target = filepath.Join(dir, "100-"+version[:12]+".zip")
			} else {
				args = append(args, "--output", target, "--json")
			}
			if mode == "partial" {
				args = append(args, "--allow-incomplete")
			}
			if mode == "unpacked-limit" {
				args = append(args, "--max-unpacked-bytes", strconv.Itoa(unpackedBytes-1))
			}
			if err := os.WriteFile(target, []byte("previous"), 0600); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			err := run(context.Background(), args, &out)
			if len(requests) != 2 || requests[0] != "/api/v1/projects/100/resolve?rev=~1" || strings.Contains(requests[1], "allowIncomplete=true") != (mode == "partial") {
				t.Fatalf("unexpected requests %v", requests)
			}
			if mode == "refused" && (err == nil || !strings.Contains(err.Error(), "--format zip --allow-incomplete")) {
				t.Fatalf("missing ZIP recovery instructions: %v", err)
			}
			saved, readErr := os.ReadFile(target)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if mode == "complete" || mode == "partial" {
				if err != nil || !bytes.Equal(saved, body) {
					t.Fatalf("export failed: %v", err)
				}
				if mode == "partial" {
					var result struct {
						Path, VersionID   string
						MissingAssetCount int
						MissingAssets     []api.MissingAssetResponse
					}
					if err := json.Unmarshal(out.Bytes(), &result); err != nil || result.Path != target || result.VersionID != version || result.MissingAssetCount != 1 || len(result.MissingAssets) != 1 || result.MissingAssets[0] != m.MissingAssets[0] {
						t.Fatal(out.String())
					}
				} else if !strings.Contains(out.String(), target) {
					t.Fatal(out.String())
				}
			} else {
				if err == nil || string(saved) != "previous" || out.Len() != 0 {
					t.Fatalf("failed export published data: %v", err)
				}
				if mode == "unpacked-limit" && !strings.Contains(err.Error(), "--max-unpacked-bytes") {
					t.Fatal(err)
				}
				if mode == "refused" || mode == "unexpected-partial" {
					if e, ok := err.(*cliError); !ok || e.exit != 4 {
						t.Fatalf("expected incomplete error: %v", err)
					}
				}
			}
			files, err := os.ReadDir(dir)
			if err != nil || len(files) != 1 {
				t.Fatalf("unexpected temporary files: %v", files)
			}
		})
	}
}

func TestExportManifestSize(t *testing.T) {
	manifest := &zip.File{FileHeader: zip.FileHeader{Name: exportManifestPath, UncompressedSize64: maxExportManifestBytes}}
	entries := []*zip.File{manifest}
	if _, err := indexExportFiles(context.Background(), entries, maxExportManifestBytes+1); err != nil {
		t.Fatal(err)
	}
	manifest.UncompressedSize64++
	if _, err := indexExportFiles(context.Background(), entries, maxExportManifestBytes+1); err == nil || !strings.Contains(err.Error(), exportManifestPath) {
		t.Fatalf("expected manifest size error, got %v", err)
	}
}

func TestCancelDuringZipEntry(t *testing.T) {
	var buf bytes.Buffer
	z := zip.NewWriter(&buf)
	w, err := z.CreateHeader(&zip.FileHeader{Name: "project.sb", Method: zip.Store})
	if err != nil {
		t.Fatal(err)
	}
	const size = 96 << 10
	if _, err := w.Write(make([]byte, size)); err != nil {
		t.Fatal(err)
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	archive, err := zip.NewReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	written := 0
	err = readZipEntry(ctx, archive.File[0], writeFunc(func(p []byte) (int, error) {
		written += len(p)
		cancel()
		return len(p), nil
	}))
	if !errors.Is(err, context.Canceled) || written == 0 || written >= size {
		t.Fatalf("canceled after %d of %d bytes: %v", written, size, err)
	}
}

func TestNativeExportCommand(t *testing.T) {
	asset := []byte("<svg/>")
	assetName := fmt.Sprintf("%x.svg", md5.Sum(asset))
	source := []byte(fmt.Sprintf(`{"targets":[{"isStage":true,"costumes":[{"md5ext":%q}]}]}`, assetName))
	id := fmt.Sprintf("%x", sha256.Sum256(source))
	makeSB3 := func(name string) []byte {
		t.Helper()
		var data bytes.Buffer
		z := zip.NewWriter(&data)
		entry, err := z.Create("project.json")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entry.Write(source); err != nil {
			t.Fatal(err)
		}
		entry, err = z.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = entry.Write(asset); err != nil {
			t.Fatal(err)
		}
		if err := z.Close(); err != nil {
			t.Fatal(err)
		}
		return data.Bytes()
	}
	data := makeSB3(assetName)
	prefix := "/api/v1/projects/100/versions/" + id
	body := data
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.RequestURI() {
		case "/api/v1/projects/100/resolve?rev=~1":
			fmt.Fprintf(w, `{"projectId":100,"historyId":12,"versionId":%q}`, id)
		case prefix + "?historyId=12":
			fmt.Fprintf(w, `{"projectId":100,"version":{"versionId":%q,"format":"scratch3_json","complete":true}}`, id)
		case prefix + "/export?format=scratch&historyId=12":
			w.Header().Set("Content-Type", "application/zip")
			w.Write(body)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	dir := t.TempDir()
	args := []string{"export", "100~1", dir, "--api-url", server.URL, "--format", "scratch"}
	if err := run(t.Context(), args, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "100-"+id[:12]+".sb3")
	wrongName := strings.Repeat("0", 32) + ".svg"
	body = makeSB3(wrongName)
	if err := run(t.Context(), args, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), wrongName) {
		t.Fatalf("expected asset digest mismatch, got %v", err)
	}
	body = data[:len(data)-20]
	if err := run(t.Context(), args, &bytes.Buffer{}); err == nil {
		t.Fatal("accepted truncated SB3")
	}
	got, err := os.ReadFile(target)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("damaged previous output: %v", err)
	}
}

func TestVerifyScratchOriginals(t *testing.T) {
	sb2, err := os.ReadFile("../../testdata/m1/scratch/project.sb2")
	if err != nil {
		t.Fatal(err)
	}
	for format, data := range map[string][]byte{"scratch1_binary": []byte("ScratchV02fixture"), "sb2_zip": sb2} {
		t.Run(format, func(t *testing.T) {
			version := fmt.Sprintf("%x", sha256.Sum256(data))
			verify := func() error {
				detail := api.ProjectVersionDetailResponse{Version: api.ProjectVersionResponse{Format: format, VersionID: version}}
				return verifyScratch(t.Context(), bytes.NewReader(data), int64(len(data)), detail, nil, 1<<30)
			}
			if err := verify(); err != nil {
				t.Fatal(err)
			}
			data[0] ^= 1
			if err := verify(); err == nil || !strings.Contains(err.Error(), "SHA-256") {
				t.Fatalf("expected original digest mismatch, got %v", err)
			}
		})
	}
}

func TestNativeSB2VersionBinding(t *testing.T) {
	asset := "<svg/>"
	name := fmt.Sprintf("%x.svg", md5.Sum([]byte(asset)))
	source := fmt.Sprintf(`{"objName":"Stage","costumes":[{"baseLayerMD5":%q}],"scripts":[]}`, name)
	id := fmt.Sprintf("%x", sha256.Sum256([]byte(source)))
	prefix := "/api/v1/projects/100/versions/" + id
	expected, _, err := scratch.RestoreSB2([]byte(source))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		mode, project, content, raw string
		size                        int
	}{
		{"valid", string(expected), asset, source, len(asset)},
		{"wrong-script", strings.Replace(string(expected), `"scripts":[]`, `"scripts":[[0,0,[["whenGreenFlag"]]]]`, 1), asset, source, len(asset)},
		{"wrong-asset", string(expected), "<bad/>", source, len(asset)},
		{"wrong-size", string(expected), asset, source, len(asset) + 1},
		{"wrong-source", string(expected), asset, source + " ", len(asset)},
		{"missing-asset", string(expected), "", source, len(asset)},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			var buf bytes.Buffer
			z := zip.NewWriter(&buf)
			for path, content := range map[string]string{"project.json": tc.project, "0.svg": tc.content} {
				if content == "" {
					continue
				}
				entry, err := z.Create(path)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = entry.Write([]byte(content)); err != nil {
					t.Fatal(err)
				}
			}
			if err := z.Close(); err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.RequestURI() {
				case "/api/v1/projects/100/resolve?rev=~1":
					fmt.Fprintf(w, `{"projectId":100,"historyId":12,"versionId":%q}`, id)
				case prefix + "?historyId=12":
					fmt.Fprintf(w, `{"projectId":100,"version":{"versionId":%q,"format":"scratch2_json","complete":true},"assets":[{"md5ext":%q,"byteSize":%d}]}`, id, name, tc.size)
				case prefix + "/raw?historyId=12":
					w.Header().Set("Content-Type", "application/octet-stream")
					fmt.Fprint(w, tc.raw)
				case prefix + "/export?format=scratch&historyId=12":
					w.Header().Set("Content-Type", "application/zip")
					w.Write(buf.Bytes())
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			target := filepath.Join(t.TempDir(), "result.sb2")
			if err := os.WriteFile(target, []byte("previous"), 0600); err != nil {
				t.Fatal(err)
			}
			err := run(t.Context(), []string{"export", "100~1", "--format", "scratch", "--api-url", server.URL, "--output", target}, &bytes.Buffer{})
			want := []byte("previous")
			if tc.mode == "valid" {
				want = buf.Bytes()
			}
			if (err == nil) != (tc.mode == "valid") {
				t.Fatalf("unexpected export result: %v", err)
			}
			got, err := os.ReadFile(target)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("unexpected published file: %v", err)
			}
		})
	}
}
