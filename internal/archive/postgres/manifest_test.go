package postgres

import (
	"errors"
	"strings"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
)

func TestCanonicalManifest(t *testing.T) {
	file := archiveapi.RepositoryFile{Path: "素材/a&b.svg", SHA256: strings.Repeat("a", 64), Size: 3}
	encoded, digest, err := canonicalManifest([]archiveapi.RepositoryFile{file})
	want := `[{"path":"素材/a\u0026b.svg","sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","size":3}]`
	if err != nil || string(encoded) != want || digest != "a734761defc65315d35d35c5a23a0f36396289c1b70e97debd7b812fe2dcea52" {
		t.Fatalf("spec manifest vector: %s, %s, %v", encoded, digest, err)
	}
	encoded, digest, err = canonicalManifest([]archiveapi.RepositoryFile{})
	if err != nil || string(encoded) != "[]" || digest != "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945" {
		t.Fatalf("empty manifest: %s, %s, %v", encoded, digest, err)
	}
	validFile := func(path string) archiveapi.RepositoryFile {
		return archiveapi.RepositoryFile{Path: path, SHA256: file.SHA256, Size: 3}
	}
	for _, path := range []string{"", "/a", "a/", ".", "a/../b", "a//b", "a\\b", "a\x00b", "a\u0085b", "a/\xff", "a/.git/config", ".GIT/config"} {
		if _, _, err := canonicalManifest([]archiveapi.RepositoryFile{validFile(path)}); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("path %q: expected invalid argument, got %v", path, err)
		}
	}
	for _, files := range [][]archiveapi.RepositoryFile{
		nil,
		{validFile("a"), validFile("a"), validFile("b")},
		{validFile("a"), validFile("a-"), validFile("a/b")},
		{{Path: "a", SHA256: "invalid", Size: 1}},
		{{Path: "a", SHA256: file.SHA256, Size: -1}},
	} {
		if _, _, err := canonicalManifest(files); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("files %v: expected invalid argument, got %v", files, err)
		}
	}
}

func TestManifestDigestIsIndependentOfFileOrder(t *testing.T) {
	a := archiveapi.RepositoryFile{Path: "a & b", SHA256: strings.Repeat("b", 64), Size: 0}
	z := archiveapi.RepositoryFile{Path: "z", SHA256: strings.Repeat("a", 64), Size: 7}
	// The file array is sorted by path. The bytes and field order of each entry
	// also contribute to every existing tree digest.
	const canonical = `[{"path":"a \u0026 b","sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","size":0},{"path":"z","sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","size":7}]`
	const want = "f0ebcaa4db6a73e2826fc4f3d09bccb925d9fabf83728fe6c4c9e16c0b8445dc"
	for _, files := range [][]archiveapi.RepositoryFile{{a, z}, {z, a}} {
		got, digest, err := canonicalManifest(files)
		if err != nil || string(got) != canonical || digest != want {
			t.Fatalf("manifest = %s, digest = %s, error = %v", got, digest, err)
		}
	}
}
