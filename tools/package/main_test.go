package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPackagePreservesConfigurationUnlessClean(t *testing.T) {
	root := testRepository(t)
	output := filepath.Join(root, "_package")
	build := func(_ string, name, target string) error {
		return os.WriteFile(target, []byte("binary:"+name), 0755)
	}
	if err := packageServices(root, output, false, build); err != nil {
		t.Fatal(err)
	}
	configuration := filepath.Join(output, "rescratch-web", "rescratch-web.yaml")
	if err := os.WriteFile(configuration, []byte("edited: true\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := packageServices(root, output, false, build); err != nil {
		t.Fatal(err)
	}
	assertFile(t, configuration, "edited: true\n")
	if err := packageServices(root, output, true, build); err != nil {
		t.Fatal(err)
	}
	assertFile(t, configuration, "template: rescratch-web\n")
	for _, name := range services {
		assertFile(t, filepath.Join(output, name, name), "binary:"+name)
		assertFile(t, filepath.Join(output, name, name+".yaml"), "template: "+name+"\n")
	}
}

func TestPackageRejectsOtherOutput(t *testing.T) {
	root := testRepository(t)
	outside := filepath.Join(t.TempDir(), "_package")
	called := false
	err := packageServices(root, outside, true, func(string, string, string) error {
		called = true
		return nil
	})
	if err == nil || called {
		t.Fatalf("unsafe output accepted: %v", err)
	}
}

func testRepository(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "go.mod"), []byte("module github.com/goplus/rescratch\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "config"), 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range services {
		path := filepath.Join(root, "config", name+".example.yaml")
		if err := os.WriteFile(path, []byte("template: "+name+"\n"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func assertFile(t *testing.T, path, want string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != want {
		t.Fatalf("%s = %q, want %q", path, data, want)
	}
}
