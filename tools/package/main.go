// 打包命令为每个常驻服务生成独立目录，包含可执行文件和同名配置文件。
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

var services = []string{"rescratch-archive", "rescratch-web", "rescratch-sync", "rescratch-executor", "rescratch-scheduler", "rescratch-discovery", "rescratch-monitor"}

func main() {
	flags := flag.NewFlagSet("package", flag.ExitOnError)
	clean := flags.Bool("clean", false, "rebuild binaries and restore default YAML while preserving runtime data")
	flags.Parse(os.Args[1:])
	if flags.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected command arguments")
		os.Exit(2)
	}
	root, err := findRoot()
	if err == nil {
		err = packageServices(root, filepath.Join(root, "_package"), *clean, buildService)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func findRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("get working directory: %w", err)
	}
	for {
		if isRepositoryRoot(dir) {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("rescratch repository root not found")
		}
		dir = parent
	}
}

func packageServices(root, output string, clean bool, build func(string, string, string) error) error {
	if err := validateOutput(root, output); err != nil {
		return err
	}
	for _, name := range services {
		dir := filepath.Join(output, name)
		if err := os.MkdirAll(dir, 0755); err != nil {
			return fmt.Errorf("create %s package: %w", name, err)
		}
		binary := filepath.Join(dir, name)
		if err := build(root, name, binary); err != nil {
			return err
		}
		template := filepath.Join(root, "config", configTemplate(name))
		configuration := filepath.Join(dir, name+".yaml")
		var err error
		if clean {
			err = copyReplacing(template, configuration)
		} else {
			err = copyIfAbsent(template, configuration)
		}
		if err != nil {
			return fmt.Errorf("package %s configuration: %w", name, err)
		}
	}
	return nil
}

// configTemplate 返回服务对应的配置模板名称。Scheduler 的可执行文件带
// rescratch- 前缀，配置文件沿用 scheduler.example.yaml 的历史名称。
func configTemplate(name string) string {
	if name == "rescratch-scheduler" {
		return "scheduler.example.yaml"
	}
	return name + ".example.yaml"
}

func validateOutput(root, output string) error {
	root, err := filepath.Abs(root)
	if err != nil {
		return fmt.Errorf("resolve repository root: %w", err)
	}
	output, err = filepath.Abs(output)
	if err != nil {
		return fmt.Errorf("resolve package directory: %w", err)
	}
	if output != filepath.Join(root, "_package") {
		return errors.New("package output must be the repository _package directory")
	}
	if !isRepositoryRoot(root) {
		return errors.New("package output is not inside a rescratch repository")
	}
	return nil
}

func isRepositoryRoot(root string) bool {
	module, err := os.ReadFile(filepath.Join(root, "go.mod"))
	return err == nil && modulePath(module) == "github.com/goplus/rescratch"
}

func modulePath(goMod []byte) string {
	for _, line := range strings.Split(string(goMod), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] != "module" {
			continue
		}
		if path, err := strconv.Unquote(fields[1]); err == nil {
			return path
		}
		return fields[1]
	}
	return ""
}

func buildService(root, name, target string) error {
	temp, err := os.CreateTemp(filepath.Dir(target), "."+name+"-*")
	if err != nil {
		return fmt.Errorf("prepare %s binary: %w", name, err)
	}
	temporary := temp.Name()
	if err := temp.Close(); err != nil {
		_ = os.Remove(temporary)
		return fmt.Errorf("prepare %s binary: %w", name, err)
	}
	defer os.Remove(temporary)
	command := exec.Command("go", "build", "-trimpath", "-o", temporary, "./cmd/"+name)
	command.Dir = root
	command.Stdout = os.Stdout
	command.Stderr = os.Stderr
	if err := command.Run(); err != nil {
		return fmt.Errorf("build %s: %w", name, err)
	}
	if err := replaceFile(temporary, target, os.Rename); err != nil {
		return fmt.Errorf("install %s binary: %w", name, err)
	}
	return nil
}

func copyIfAbsent(source, target string) error {
	output, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	ok := false
	closed := false
	defer func() {
		if !closed {
			_ = output.Close()
		}
		if !ok {
			_ = os.Remove(target)
		}
	}()
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	if _, err := io.Copy(output, input); err != nil {
		return err
	}
	err = output.Close()
	closed = true
	if err != nil {
		return err
	}
	ok = true
	return nil
}

func copyReplacing(source, target string) error {
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	temporary, err := os.CreateTemp(filepath.Dir(target), "."+filepath.Base(target)+"-*")
	if err != nil {
		return err
	}
	temporaryName := temporary.Name()
	defer os.Remove(temporaryName)
	if err := temporary.Chmod(0644); err != nil {
		_ = temporary.Close()
		return err
	}
	if _, err := io.Copy(temporary, input); err != nil {
		_ = temporary.Close()
		return err
	}
	if err := temporary.Close(); err != nil {
		return err
	}
	return replaceFile(temporaryName, target, os.Rename)
}

func replaceFile(source, target string, rename func(string, string) error) error {
	firstErr := rename(source, target)
	if firstErr == nil {
		return nil
	}
	if _, err := os.Stat(target); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return firstErr
		}
		return errors.Join(firstErr, fmt.Errorf("inspect existing target: %w", err))
	}
	backupFile, err := os.CreateTemp(filepath.Dir(target), "."+filepath.Base(target)+".backup-*")
	if err != nil {
		return errors.Join(firstErr, fmt.Errorf("prepare backup: %w", err))
	}
	backup := backupFile.Name()
	if closeErr := backupFile.Close(); closeErr != nil {
		_ = os.Remove(backup)
		return errors.Join(firstErr, fmt.Errorf("prepare backup: %w", closeErr))
	}
	if err := os.Remove(backup); err != nil {
		return errors.Join(firstErr, fmt.Errorf("prepare backup: %w", err))
	}
	removeBackup := true
	defer func() {
		if removeBackup {
			_ = os.Remove(backup)
		}
	}()
	if err := rename(target, backup); err != nil {
		return errors.Join(firstErr, fmt.Errorf("back up existing target: %w", err))
	}
	if err := rename(source, target); err != nil {
		if restoreErr := rename(backup, target); restoreErr != nil {
			removeBackup = false
			return errors.Join(err, fmt.Errorf("restore existing target (backup preserved at %s): %w", backup, restoreErr))
		}
		return err
	}
	if err := os.Remove(backup); err != nil {
		removeBackup = false
		return fmt.Errorf("remove backup %s: %w", backup, err)
	}
	removeBackup = false
	return nil
}
