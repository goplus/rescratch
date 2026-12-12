package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/gofrs/flock"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/spf13/pflag"
)

const workingState = ".rescratch/worktree.json"

type repoWorktree struct {
	Repo   string                      `json:"repoId"`
	Commit *string                     `json:"commitId"`
	Files  []archiveapi.RepositoryFile `json:"files"`
}

func (w *repoWorktree) save(ctx context.Context) error {
	tmp, err := stageOutput(workingState)
	if err != nil {
		return err
	}
	defer tmp.discard()
	if err = json.NewEncoder(tmp).Encode(w); err != nil {
		return err
	}
	return tmp.publish(ctx, workingState)
}

func archiveURL() string {
	if endpoint := os.Getenv("RESCRATCH_GIT_URL"); endpoint != "" {
		return endpoint
	}
	return "http://127.0.0.1:8092"
}

func runRepository(ctx context.Context, args []string, out io.Writer) (err error) {
	command := args[0]
	args = args[1:]
	if command == "repo" {
		if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
			_, err := io.WriteString(out, help)
			return err
		}
		if len(args) == 0 || (args[0] != "create" && args[0] != "cat" && args[0] != "import") {
			return invalid("repo 需要 create、import 或 cat")
		}
		command = "repo " + args[0]
		args = args[1:]
	}
	flags := pflag.NewFlagSet(command, pflag.ContinueOnError)
	flags.SetOutput(io.Discard)
	address := flags.String("git-url", archiveURL(), "")
	var repo, commit, message, version, key string
	switch command {
	case "repo import":
		flags.StringVar(&version, "version", "", "")
		flags.StringVar(&key, "request-id", "", "")
	case "init":
		flags.StringVar(&repo, "repo", "", "")
	case "ls", "repo cat":
		flags.StringVar(&commit, "commit", "", "")
	case "push":
		flags.StringVarP(&message, "message", "m", "", "")
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			_, err := io.WriteString(out, help)
			return err
		}
		return invalid(err.Error())
	}
	want := 0
	if command == "repo cat" || command == "repo create" || command == "repo import" {
		want = 1
	}
	if flags.NArg() != want {
		return invalid("参数数量不正确，请运行 rescratch --help")
	}
	token := os.Getenv("RESCRATCH_STORAGE_TOKEN")
	if reader := os.Getenv("RESCRATCH_READ_TOKEN"); reader != "" && command != "repo create" && command != "push" {
		token = reader
	}
	client := archiveapi.RepositoryClient{AllowLoopbackHTTP: true, BaseURL: *address, Token: token, Client: http.DefaultClient, MaxObjectBytes: 1 << 30}
	if partner, set := os.LookupEnv("RESCRATCH_PARTNER_TOKEN"); set {
		if partner == "" {
			return invalid("RESCRATCH_PARTNER_TOKEN 为空")
		}
		client.Partner = true
		client.Token = partner
		defer func() {
			var response interface{ HTTPStatus() int }
			if !errors.As(err, &response) {
				return
			}
			switch response.HTTPStatus() {
			case 401:
				err = fmt.Errorf("请检查接入凭据是否已过期或撤销：%w", err)
			case 403:
				err = fmt.Errorf("只能写入自己创建的仓库，官方作品请先用 repo import 导入副本：%w", err)
			case 409:
				switch command {
				case "repo create":
					err = fmt.Errorf("仓库名已存在，请换一个名称：%w", err)
				case "push":
					err = fmt.Errorf("请先检查远端版本并拉取变更：%w", err)
				case "repo import":
					err = fmt.Errorf("请核对请求编号与来源版本是否一致，以及归档是否完整：%w", err)
				}
			}
		}()
	}
	if command == "repo import" {
		id, err := strconv.ParseInt(flags.Arg(0), 10, 64)
		if !client.Partner || err != nil || id <= 0 || key == "" {
			return invalid("repo import 需要 RESCRATCH_PARTNER_TOKEN、作品 ID 和 --request-id")
		}
		result, err := client.ImportProject(ctx, id, version, key)
		if err != nil {
			return err
		}
		return json.NewEncoder(out).Encode(result)
	}
	if command == "repo create" {
		return client.EnsureRepo(ctx, flags.Arg(0))
	}
	if command == "init" {
		if repo == "" {
			return invalid("init 需要 --repo")
		}
		head, err := client.Head(ctx, repo)
		if err != nil {
			return err
		}
		tree := repoWorktree{Repo: repo, Files: []archiveapi.RepositoryFile{}}
		var files []archiveapi.RepositoryFile
		if head != nil {
			files, err = client.Files(ctx, repo, *head)
			if err != nil {
				return err
			}
		}
		// 已初始化的目录拒绝重复 init；上次中断留下的半成品清理后重建。
		if info, statErr := os.Lstat(".rescratch"); statErr == nil && info.IsDir() {
			if _, readErr := os.ReadFile(workingState); readErr == nil {
				return invalid("当前目录已初始化，请删除 .rescratch 后重新运行")
			}
			if removeErr := os.RemoveAll(".rescratch"); removeErr != nil {
				return fmt.Errorf("清理未完成的工作区: %w", removeErr)
			}
		}
		if err := os.Mkdir(".rescratch", 0700); err != nil {
			return fmt.Errorf("创建工作区: %w", err)
		}
		if head == nil {
			err = tree.save(ctx)
		} else {
			err = installRepositorySnapshot(ctx, client, &tree, *head, files)
		}
		if err != nil {
			// 目录里可能已经写入暂存文件，必须整目录删除，否则下次 init 会 EEXIST。
			_ = os.RemoveAll(".rescratch")
		}
		return err
	}
	info, err := os.Lstat(".rescratch")
	if err != nil || !info.IsDir() {
		return invalid("请先在当前目录运行 rescratch init --repo <repoId>")
	}
	lock := flock.New(".rescratch/worktree.lock")
	locked, err := lock.TryLock()
	if err != nil {
		return err
	}
	if !locked {
		return errors.New("工作区正在使用")
	}
	defer lock.Unlock()
	raw, err := os.ReadFile(workingState)
	if errors.Is(err, fs.ErrNotExist) {
		return invalid("工作区不完整，请重新运行 rescratch init --repo <repoId>")
	}
	if err != nil {
		return err
	}
	var tree repoWorktree
	if err = json.Unmarshal(raw, &tree); err != nil {
		return err
	}
	switch command {
	case "pull":
		return pullRepository(ctx, client, &tree)
	case "status", "push":
		files, err := workingFiles()
		if err != nil {
			return err
		}
		if command == "status" {
			return printFileChanges(out, tree.Files, files)
		}
		if strings.TrimSpace(message) == "" {
			return invalid("push 需要 -m 提交说明")
		}
		if slices.Equal(files, tree.Files) && tree.Commit != nil {
			_, err := fmt.Fprintln(out, *tree.Commit)
			return err
		}
		return pushRepository(ctx, client, &tree, files, message, out)
	}
	if commit == "" {
		head, err := client.Head(ctx, tree.Repo)
		if err != nil {
			return err
		}
		if head == nil {
			if command == "ls" {
				return nil
			}
			return errors.New("仓库还没有提交")
		}
		commit = *head
	}
	if command == "ls" {
		files, err := client.Files(ctx, tree.Repo, commit)
		if err != nil {
			return err
		}
		for _, f := range files {
			if _, err = fmt.Fprintln(out, f.Path); err != nil {
				return err
			}
		}
		return nil
	}
	body, err := client.OpenFile(ctx, tree.Repo, commit, flags.Arg(0))
	if err != nil {
		return err
	}
	defer body.Close()
	_, err = io.Copy(out, body)
	return err
}

func workingFiles() ([]archiveapi.RepositoryFile, error) {
	files := []archiveapi.RepositoryFile{}
	err := fs.WalkDir(os.DirFS("."), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || path == "." {
			return err
		}
		if strings.EqualFold(d.Name(), ".git") || strings.EqualFold(d.Name(), ".rescratch") {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("工作区仅支持普通文件: %s", path)
		}
		if _, err = localRepoPath(path); err != nil {
			return err
		}
		f, err := os.Open(filepath.FromSlash(path))
		if err != nil {
			return err
		}
		h := sha256.New()
		n, err := io.Copy(h, f)
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		files = append(files, archiveapi.RepositoryFile{Path: path, SHA256: fmt.Sprintf("%x", h.Sum(nil)), Size: n})
		return nil
	})
	slices.SortFunc(files, func(a, b archiveapi.RepositoryFile) int { return strings.Compare(a.Path, b.Path) })
	return files, err
}

func fileIndex(files []archiveapi.RepositoryFile) map[string]archiveapi.RepositoryFile {
	index := make(map[string]archiveapi.RepositoryFile, len(files))
	for _, f := range files {
		index[f.Path] = f
	}
	return index
}

func printFileChanges(out io.Writer, base, local []archiveapi.RepositoryFile) error {
	old, current := fileIndex(base), fileIndex(local)
	for _, f := range local {
		flag := "M"
		if _, ok := old[f.Path]; !ok {
			flag = "A"
		} else if old[f.Path] == f {
			continue
		}
		if _, err := fmt.Fprintln(out, flag, f.Path); err != nil {
			return err
		}
	}
	for _, f := range base {
		if _, ok := current[f.Path]; !ok {
			if _, err := fmt.Fprintln(out, "D", f.Path); err != nil {
				return err
			}
		}
	}
	return nil
}

func pushRepository(ctx context.Context, client archiveapi.RepositoryClient, w *repoWorktree, files []archiveapi.RepositoryFile, message string, out io.Writer) error {
	for _, f := range files {
		_, ok, err := client.Check(ctx, w.Repo, "sha256", f.SHA256)
		if err != nil {
			return err
		}
		if ok {
			continue
		}
		if f.Size > client.MaxObjectBytes {
			return fmt.Errorf("文件超过上传上限: %s", f.Path)
		}
		file, err := os.Open(filepath.FromSlash(f.Path))
		if err != nil {
			return err
		}
		err = client.Upload(ctx, w.Repo, archiveapi.Object{SHA256: f.SHA256, Size: f.Size}, "", file)
		if err = errors.Join(err, file.Close()); err != nil {
			return fmt.Errorf("上传 %s: %w", f.Path, err)
		}
	}
	// Identical retries must recover the published commit even if its response was lost.
	intent, err := json.Marshal([]any{w.Repo, w.Commit, files, message})
	if err != nil {
		return err
	}
	operation := fmt.Sprintf("cli-%x", sha256.Sum256(intent))
	commit, err := client.CommitMain(ctx, w.Repo, operation, w.Commit, files, message)
	if err != nil {
		return err
	}
	w.Commit, w.Files = &commit, files
	if err = w.save(ctx); err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, commit)
	return err
}
