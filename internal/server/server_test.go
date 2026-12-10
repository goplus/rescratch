package server

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestConfigPathPrecedence(t *testing.T) {
	executable := func() (string, error) { return filepath.Join("", "opt", "rescratch", "rescratch-web"), nil }
	for _, tc := range []struct {
		name string
		env  string
		args []string
		want string
	}{
		{"next to executable", "", nil, filepath.Join("opt", "rescratch", "rescratch-web.yaml")},
		{"environment", "deploy/web.yaml", nil, "deploy/web.yaml"},
		{"flag over environment", "deploy/web.yaml", []string{"-config", "test/web.yaml"}, "test/web.yaml"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, err := configPath("rescratch-web", tc.args, func(string) string { return tc.env }, executable)
			if err != nil {
				t.Fatal(err)
			}
			if path != tc.want {
				t.Fatalf("path = %q, want %q", path, tc.want)
			}
		})
	}
}

func TestConfigPathDoesNotDependOnWorkingDirectory(t *testing.T) {
	before, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())
	path, err := configPath("rescratch-archive", nil, func(string) string { return "" }, func() (string, error) {
		return filepath.Join(before, "_package", "rescratch-archive", "rescratch-archive"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(before, "_package", "rescratch-archive", "rescratch-archive.yaml")
	if path != want {
		t.Fatalf("path = %q, want %q", path, want)
	}
}

func TestConfigPathErrors(t *testing.T) {
	failed := errors.New("executable unavailable")
	if _, err := configPath("rescratch-web", nil, func(string) string { return "" }, func() (string, error) {
		return "", failed
	}); !errors.Is(err, failed) {
		t.Fatalf("executable error = %v", err)
	}
	if _, err := configPath("rescratch-web", []string{"extra"}, func(string) string { return "config.yaml" }, nil); err == nil {
		t.Fatal("extra argument accepted")
	}
	path, err := configPath("rescratch-web", []string{"-config", "explicit.yaml"}, func(string) string { return "" }, func() (string, error) {
		return "", failed
	})
	if err != nil || path != "explicit.yaml" {
		t.Fatalf("explicit configuration depended on executable: %q, %v", path, err)
	}
}
