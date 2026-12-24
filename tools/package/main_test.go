package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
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
	objects := filepath.Join(output, "rescratch-archive", "data", "objects", "object")
	if err := os.MkdirAll(filepath.Dir(objects), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(objects, []byte("archive data"), 0644); err != nil {
		t.Fatal(err)
	}
	unknown := filepath.Join(output, "rescratch-web", "operator-notes.txt")
	if err := os.WriteFile(unknown, []byte("keep me"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := packageServices(root, output, false, build); err != nil {
		t.Fatal(err)
	}
	assertFile(t, configuration, "edited: true\n")
	buildFailure := errors.New("build failed")
	if err := packageServices(root, output, true, func(string, string, string) error {
		return buildFailure
	}); !errors.Is(err, buildFailure) {
		t.Fatalf("clean build failure = %v", err)
	}
	assertFile(t, configuration, "edited: true\n")
	assertFile(t, objects, "archive data")
	assertFile(t, unknown, "keep me")
	if err := packageServices(root, output, true, build); err != nil {
		t.Fatal(err)
	}
	assertFile(t, configuration, "template: rescratch-web\n")
	// 独立列出需要交付的服务，避免打包清单漏项时测试也跟着跳过。
	for _, name := range []string{"rescratch-archive", "rescratch-web", "rescratch-sync", "rescratch-executor", "rescratch-scheduler", "rescratch-discovery"} {
		assertFile(t, filepath.Join(output, name, name), "binary:"+name)
		assertFile(t, filepath.Join(output, name, name+".yaml"), "template: "+name+"\n")
	}
	assertFile(t, objects, "archive data")
	assertFile(t, unknown, "keep me")
}

func TestCopyIfAbsentDoesNotRequireTemplateForExistingConfiguration(t *testing.T) {
	target := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(target, []byte("edited\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := copyIfAbsent(filepath.Join(t.TempDir(), "missing.yaml"), target); err != nil {
		t.Fatal(err)
	}
	assertFile(t, target, "edited\n")
}

func TestCopyIfAbsentRemovesIncompleteTarget(t *testing.T) {
	target := filepath.Join(t.TempDir(), "service.yaml")
	if err := copyIfAbsent(filepath.Join(t.TempDir(), "missing.yaml"), target); err == nil {
		t.Fatal("missing template was accepted")
	}
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("incomplete target remains: %v", err)
	}
}

func TestCopyReplacingPreservesTargetWhenTemplateIsMissing(t *testing.T) {
	target := filepath.Join(t.TempDir(), "service.yaml")
	if err := os.WriteFile(target, []byte("edited\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := copyReplacing(filepath.Join(t.TempDir(), "missing.yaml"), target); err == nil {
		t.Fatal("missing template was accepted")
	}
	assertFile(t, target, "edited\n")
}

func TestReplaceFileRestoresExistingTarget(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "service.new")
	target := filepath.Join(dir, "service")
	if err := os.WriteFile(source, []byte("new"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("old"), 0755); err != nil {
		t.Fatal(err)
	}
	installErr := errors.New("install failed")
	rename := func(from, to string) error {
		if from == source && to == target {
			return installErr
		}
		return os.Rename(from, to)
	}
	if err := replaceFile(source, target, rename); !errors.Is(err, installErr) {
		t.Fatalf("got %v, want install failure", err)
	}
	assertFile(t, target, "old")
}

func TestReplaceFilePreservesBackupWhenRestoreFails(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "service.new")
	target := filepath.Join(dir, "service")
	if err := os.WriteFile(source, []byte("new"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("old"), 0755); err != nil {
		t.Fatal(err)
	}
	installErr := errors.New("install failed")
	restoreErr := errors.New("restore failed")
	rename := func(from, to string) error {
		switch {
		case from == source && to == target:
			return installErr
		case filepath.Base(from) != "service.new" && to == target:
			return restoreErr
		default:
			return os.Rename(from, to)
		}
	}
	err := replaceFile(source, target, rename)
	if !errors.Is(err, installErr) || !errors.Is(err, restoreErr) {
		t.Fatalf("got %v, want install and restore failures", err)
	}
	backups, globErr := filepath.Glob(filepath.Join(dir, ".service.backup-*"))
	if globErr != nil || len(backups) != 1 {
		t.Fatalf("backup files = %v, err = %v", backups, globErr)
	}
	if !strings.Contains(err.Error(), backups[0]) {
		t.Fatalf("error %q does not name preserved backup %q", err, backups[0])
	}
	assertFile(t, backups[0], "old")
	if _, err := os.Stat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target after failed restore: %v", err)
	}
}

func TestModulePathAcceptsStandardFormatting(t *testing.T) {
	for _, input := range []string{
		"module github.com/goplus/rescratch\r\n\r\ngo 1.26\r\n",
		"// repository module\n\nmodule\tgithub.com/goplus/rescratch\n",
		"module \"github.com/goplus/rescratch\"\n",
		"module github.com/goplus/rescratch",
	} {
		if got := modulePath([]byte(input)); got != "github.com/goplus/rescratch" {
			t.Fatalf("modulePath(%q) = %q", input, got)
		}
	}
	if got := modulePath([]byte("module github.com/example/rescratch-extra\n")); strings.HasPrefix(got, "github.com/goplus/rescratch") {
		t.Fatalf("accepted another module: %q", got)
	}
}

func TestReplaceFileRetriesAfterBackingUpTarget(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "service.new")
	target := filepath.Join(dir, "service")
	if err := os.WriteFile(source, []byte("new"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte("old"), 0755); err != nil {
		t.Fatal(err)
	}
	attempts := 0
	rename := func(from, to string) error {
		if from == source && to == target {
			attempts++
			if attempts == 1 {
				return errors.New("target cannot be replaced in place")
			}
		}
		return os.Rename(from, to)
	}
	if err := replaceFile(source, target, rename); err != nil {
		t.Fatal(err)
	}
	assertFile(t, target, "new")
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
		filename := name + ".example.yaml"
		if name == "rescratch-scheduler" {
			filename = "scheduler.example.yaml"
		}
		path := filepath.Join(root, "config", filename)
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
