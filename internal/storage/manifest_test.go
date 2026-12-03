package storage

import (
	"errors"
	"strings"
	"testing"

	"github.com/goplus/rescratch/model"
)

func TestCanonicalManifest(t *testing.T) {
	file := model.RepositoryFile{Path: "素材/a&b.svg", SHA256: strings.Repeat("a", 64), Size: 3}
	encoded, digest, err := CanonicalManifest([]model.RepositoryFile{file})
	want := `[{"path":"素材/a\u0026b.svg","sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","size":3}]`
	if err != nil || string(encoded) != want || digest != "a734761defc65315d35d35c5a23a0f36396289c1b70e97debd7b812fe2dcea52" {
		t.Fatalf("spec manifest vector: %s, %s, %v", encoded, digest, err)
	}
	encoded, _, err = CanonicalManifest([]model.RepositoryFile{})
	if err != nil || string(encoded) != "[]" {
		t.Fatalf("empty manifest: %s, %v", encoded, err)
	}
	validFile := func(path string) model.RepositoryFile {
		return model.RepositoryFile{Path: path, SHA256: file.SHA256, Size: 3}
	}
	for _, path := range []string{"", "/a", "a/", ".", "a/../b", "a//b", "a\\b", "a\x00b", "a\u0085b", "a/\xff", "a/.git/config", ".GIT/config"} {
		if _, _, err := CanonicalManifest([]model.RepositoryFile{validFile(path)}); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("path %q: expected invalid argument, got %v", path, err)
		}
	}
	for _, files := range [][]model.RepositoryFile{
		nil,
		{validFile("a"), validFile("a"), validFile("b")},
		{validFile("a"), validFile("a-"), validFile("a/b")},
		{{Path: "a", SHA256: "invalid", Size: 1}},
		{{Path: "a", SHA256: file.SHA256, Size: -1}},
	} {
		if _, _, err := CanonicalManifest(files); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("files %v: expected invalid argument, got %v", files, err)
		}
	}
}
