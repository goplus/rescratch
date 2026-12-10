// Command package builds the three long-running services into self-contained directories.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

var services = []string{"rescratch-archive", "rescratch-web", "rescratch-sync"}

func main() {
	flags := flag.NewFlagSet("package", flag.ExitOnError)
	clean := flags.Bool("clean", false, "remove existing packages, including edited YAML, before rebuilding")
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
		module, err := os.ReadFile(filepath.Join(dir, "go.mod"))
		if err == nil && strings.HasPrefix(string(module), "module github.com/goplus/rescratch\n") {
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
	if clean {
		if err := os.RemoveAll(output); err != nil {
			return fmt.Errorf("clean package directory: %w", err)
		}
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
		template := filepath.Join(root, "config", name+".example.yaml")
		configuration := filepath.Join(dir, name+".yaml")
		if err := copyIfAbsent(template, configuration); err != nil {
			return fmt.Errorf("package %s configuration: %w", name, err)
		}
	}
	return nil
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
	module, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil || !strings.HasPrefix(string(module), "module github.com/goplus/rescratch\n") {
		return errors.New("package output is not inside a rescratch repository")
	}
	return nil
}

func buildService(root, name, target string) error {
	temporary := target + ".tmp"
	_ = os.Remove(temporary)
	command := exec.Command("go", "build", "-trimpath", "-o", temporary, "./cmd/"+name)
	command.Dir = root
	command.Stdout = os.Stdout
	command.Stderr = os.Stderr
	if err := command.Run(); err != nil {
		_ = os.Remove(temporary)
		return fmt.Errorf("build %s: %w", name, err)
	}
	if err := os.Rename(temporary, target); err != nil {
		if removeErr := os.Remove(target); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			_ = os.Remove(temporary)
			return fmt.Errorf("replace %s binary: %w", name, removeErr)
		}
		if err = os.Rename(temporary, target); err != nil {
			_ = os.Remove(temporary)
			return fmt.Errorf("install %s binary: %w", name, err)
		}
	}
	return nil
}

func copyIfAbsent(source, target string) error {
	input, err := os.Open(source)
	if err != nil {
		return err
	}
	defer input.Close()
	output, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		_ = output.Close()
		if !ok {
			_ = os.Remove(target)
		}
	}()
	if _, err := io.Copy(output, input); err != nil {
		return err
	}
	if err := output.Close(); err != nil {
		return err
	}
	ok = true
	return nil
}
