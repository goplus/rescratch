package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	archiveapi "github.com/goplus/rescratch/api/archive"
	repository "github.com/goplus/rescratch/api/archive/client"
)

func localRepoPath(path string) (string, error) {
	if !fs.ValidPath(path) || path == "." || strings.Contains(path, "\\") {
		return "", fmt.Errorf("无效仓库路径 %q", path)
	}
	for _, part := range strings.Split(path, "/") {
		if strings.EqualFold(part, ".rescratch") || strings.EqualFold(part, ".git") {
			return "", fmt.Errorf("保留路径 %q", path)
		}
	}
	return filepath.Localize(path)
}

func pullRepository(ctx context.Context, client repository.RepositoryClient, w *repoWorktree) error {
	head, err := client.Head(ctx, w.Repo)
	if err != nil {
		return err
	}
	if head == nil || (w.Commit != nil && *head == *w.Commit) {
		return nil
	}
	files, err := client.Files(ctx, w.Repo, *head)
	if err != nil {
		return err
	}
	return installRepositorySnapshot(ctx, client, w, *head, files)
}

func installRepositorySnapshot(ctx context.Context, client repository.RepositoryClient, w *repoWorktree, head string, files []archiveapi.RepositoryFile) error {
	local, err := workingFiles()
	if err != nil {
		return err
	}
	base, current, wanted := fileIndex(w.Files), fileIndex(local), fileIndex(files)
	for _, f := range w.Files {
		if _, err := localRepoPath(f.Path); err != nil {
			return err
		}
	}
	root, err := os.OpenRoot(".")
	if err != nil {
		return err
	}
	defer root.Close()
	stage, err := os.MkdirTemp(".rescratch", "pull-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	var remove []string
	for _, f := range w.Files {
		if _, keep := wanted[f.Path]; keep {
			continue
		}
		if got, exists := current[f.Path]; exists {
			if got != f {
				return fmt.Errorf("本地文件已修改: %s", f.Path)
			}
			remove = append(remove, filepath.FromSlash(f.Path))
		}
	}
	type install struct {
		tmp, path       string
		replacesTracked bool
	}
	var installs []install
	for i, f := range files {
		path, err := localRepoPath(f.Path)
		if err != nil {
			return err
		}
		got, exists := current[f.Path]
		old, tracked := base[f.Path]
		if (tracked && old == f) || (exists && got == f) {
			continue
		}
		if (exists != tracked) || (tracked && got != old) {
			return fmt.Errorf("本地文件与远端变更冲突: %s", f.Path)
		}
		if !exists {
			// 文件系统可能把不同大小写的路径解析到同一个文件。
			if info, err := root.Lstat(path); err == nil && !info.IsDir() {
				replacesRemoved := slices.ContainsFunc(remove, func(candidate string) bool {
					previous, err := root.Lstat(candidate)
					return err == nil && os.SameFile(info, previous)
				})
				if !replacesRemoved {
					return fmt.Errorf("本地文件与远端变更冲突: %s", f.Path)
				}
			}
		}
		for parent := filepath.Dir(path); parent != "."; parent = filepath.Dir(parent) {
			key := filepath.ToSlash(parent)
			if file, ok := current[key]; ok && (base[key] != file || wanted[key].Path != "") {
				return fmt.Errorf("本地文件占用目录: %s", parent)
			}
		}
		prefix := f.Path + "/"
		for _, other := range local {
			if strings.HasPrefix(other.Path, prefix) && base[other.Path] != other {
				return fmt.Errorf("目录含本地文件: %s", other.Path)
			}
		}
		if f.Size < 0 || f.Size > client.MaxObjectBytes {
			return fmt.Errorf("文件大小超限: %s", f.Path)
		}
		tmp := filepath.Join(stage, fmt.Sprint(i))
		body, err := client.OpenFile(ctx, w.Repo, head, f.Path)
		if err != nil {
			return err
		}
		dst, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0666)
		if err != nil {
			body.Close()
			return err
		}
		hash := sha256.New()
		n, copyErr := io.Copy(io.MultiWriter(dst, hash), io.LimitReader(body, f.Size+1))
		err = errors.Join(copyErr, body.Close(), dst.Close())
		if err != nil {
			return err
		}
		if n != f.Size || fmt.Sprintf("%x", hash.Sum(nil)) != f.SHA256 {
			return fmt.Errorf("下载文件校验失败: %s", f.Path)
		}
		installs = append(installs, install{tmp: tmp, path: path, replacesTracked: tracked})
	}
	for _, path := range remove {
		if err := root.Remove(path); err != nil {
			return err
		}
		for dir := filepath.Dir(path); dir != "."; dir = filepath.Dir(dir) {
			if err := root.Remove(dir); err != nil {
				break
			}
		}
	}
	for _, file := range installs {
		if err := root.MkdirAll(filepath.Dir(file.path), 0755); err != nil {
			return err
		}
		if info, err := root.Lstat(file.path); err == nil {
			if info.IsDir() {
				if err := root.Remove(file.path); err != nil {
					return err
				}
			} else if !file.replacesTracked {
				return fmt.Errorf("本地文件与远端变更冲突: %s", file.path)
			}
		}
		if err := root.Rename(file.tmp, file.path); err != nil {
			return err
		}
	}
	w.Commit, w.Files = &head, files
	return w.save(ctx)
}
