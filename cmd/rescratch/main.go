package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"
)

const help = `用法：rescratch log <作品 ID> [选项]
      rescratch cat <作品 ID 或版本引用> [选项]
      rescratch export <作品 ID 或版本引用> [目录] [选项]
      rescratch repo create <repoId> | init --repo <repoId> | status
      rescratch push -m <说明> | pull | ls [--commit ID] | repo cat <路径> [--commit ID]
      rescratch import <作品 ID> --publication <JSON> --publication-id <编号> [--objects <对象目录>]

仓库命令读取 RESCRATCH_STORAGE_TOKEN，Scratch 导入命令读取 RESCRATCH_IMPORT_TOKEN。
两者均可用 --git-url 或环境变量 RESCRATCH_GIT_URL 指定 Git Server 地址。

  --date YYYY-MM-DD       列出 UTC 当日全部记录，每页取 200 条
  --limit N               只取一页，最多 N 条（1–200，普通查询默认 50）
  --marker TOKEN          从上一页返回的游标继续
  --output PATH           指定导出文件路径（cat 默认输出到 stdout）
  --format zip|scratch    导出归档包（默认）或原生 Scratch 作品
  --allow-incomplete      ZIP 允许缺件，缺件列表随 ZIP 保存
  --json                  输出 JSON（cat 需同时指定 --output）
  --max-bytes N           下载字节上限（cat 默认 1 GiB，export 默认 4 GiB）
  --max-unpacked-bytes N  export 解压后的总字节上限（默认 4 GiB）
  --api-url URL           服务地址（默认 http://127.0.0.1:8080）
  --repo ID               init 要绑定的仓库
  -m, --message TEXT      push 的提交说明
  --commit ID             ls 和 repo cat 读取指定提交
  --git-url URL           仓库和导入命令使用的 archive 地址（默认 http://127.0.0.1:8092）
  -h, --help              显示帮助

示例：
  rescratch log 100
  rescratch log 100 --date 2026-12-02 --json
  rescratch log 100 --limit 1
  rescratch cat 382035329~1 --output project.json
  rescratch cat 382035329@721d62b8 --output project.json --json
  rescratch export 382035329~1 --output previous.zip --json
`

type cliError struct {
	exit          int
	code, message string
}

func (e *cliError) Error() string { return e.code + ": " + e.message }
func invalid(msg string) error    { return &cliError{2, "INVALID_ARGUMENT", msg} }

func run(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 || args[0] == "--help" || args[0] == "-h" {
		_, err := io.WriteString(out, help)
		return err
	}
	command := args[0]
	if command == "import" {
		return importPublication(ctx, args[1:], out)
	}
	switch command {
	case "repo", "init", "status", "push", "pull", "ls":
		return runRepository(ctx, args, out)
	}
	if command != "log" && command != "cat" && command != "export" {
		return invalid("未知命令，请运行 rescratch --help")
	}
	flags := pflag.NewFlagSet(command, pflag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var date, marker, output, format string
	var maxBytes, maxUnpackedBytes int64
	var limit int
	var allowIncomplete bool
	if command == "log" {
		flags.StringVar(&date, "date", "", "")
		flags.IntVar(&limit, "limit", 50, "")
		flags.StringVar(&marker, "marker", "", "")
	} else {
		defaultLimit := int64(1 << 30)
		if command == "export" {
			defaultLimit = 4 << 30
		}
		flags.Int64Var(&maxBytes, "max-bytes", defaultLimit, "")
		flags.StringVar(&output, "output", "", "")
		if command == "export" {
			flags.StringVar(&format, "format", "zip", "")
			flags.BoolVar(&allowIncomplete, "allow-incomplete", false, "")
			flags.Int64Var(&maxUnpackedBytes, "max-unpacked-bytes", defaultLimit, "")
		}
	}
	asJSON := flags.Bool("json", false, "")
	address := flags.String("api-url", "http://127.0.0.1:8080", "")
	showHelp := flags.BoolP("help", "h", false, "")
	if err := flags.Parse(args[1:]); err != nil {
		return invalid(err.Error())
	}
	if *showHelp {
		_, err := io.WriteString(out, help)
		return err
	}
	if flags.NArg() != 1 && !(command == "export" && flags.NArg() == 2) {
		return invalid(command + " 需要一个作品 ID 或版本引用")
	}
	ref := flags.Arg(0)
	idText, rev := ref, ""
	if i := strings.IndexAny(ref, "@~"); command != "log" && i >= 0 {
		idText, rev = ref[:i], ref[i:]
	}
	id, err := strconv.ParseInt(idText, 10, 64)
	if err != nil || id <= 0 || strings.HasPrefix(idText, "+") {
		return invalid("作品 ID 必须是正整数")
	}
	if command != "log" && maxBytes <= 0 {
		return invalid("--max-bytes 必须是正整数")
	}
	if command == "log" && (limit < 1 || limit > maxHistoryPageSize) {
		return invalid("--limit 范围为 1–200")
	}
	if flags.Changed("date") {
		if _, err := time.Parse(time.DateOnly, date); err != nil {
			return invalid("--date 请使用 YYYY-MM-DD")
		}
	}
	endpoint, err := url.Parse(*address)
	if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return invalid("--api-url 需要 HTTP 或 HTTPS 服务地址")
	}
	endpoint = endpoint.JoinPath("api/v1/projects", strconv.FormatInt(id, 10))
	if command == "export" {
		if maxUnpackedBytes <= 0 {
			return invalid("--max-unpacked-bytes 必须是正整数")
		}
		if flags.Changed("output") && (output == "" || flags.NArg() == 2) {
			return invalid("请指定输出目录或使用 --output 指定文件")
		}
		if format != "zip" && format != "scratch" {
			return invalid("--format 仅支持 zip 或 scratch")
		}
		if format == "scratch" && allowIncomplete {
			return invalid("--allow-incomplete 仅适用于 ZIP 归档")
		}
		return exportVersion(ctx, endpoint, id, rev, flags.Arg(1), output, format, allowIncomplete, *asJSON, maxBytes, maxUnpackedBytes, out)
	}
	if command == "cat" {
		if output == "" && (*asJSON || flags.Changed("output")) {
			return invalid("cat 需要有效的 --output 路径才能写文件或输出 JSON")
		}
		return cat(ctx, endpoint, id, rev, output, *asJSON, maxBytes, out)
	}
	endpoint = endpoint.JoinPath("versions")
	allPages := date != "" && !flags.Changed("limit")
	if allPages {
		limit = maxHistoryPageSize
	}
	page, err := loadHistory(ctx, jsonClient, endpoint, date, limit, marker, allPages)
	if err != nil {
		return err
	}
	return printHistory(out, page, *asJSON)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:], os.Stdout)
	stop()
	os.Exit(reportError(os.Stderr, err))
}

func reportError(stderr io.Writer, err error) int {
	if err != nil {
		var failure *cliError
		if errors.As(err, &failure) {
			fmt.Fprintln(stderr, failure)
			return failure.exit
		}
		var response interface{ HTTPStatus() int }
		if errors.As(err, &response) {
			switch response.HTTPStatus() {
			case http.StatusBadRequest:
				fmt.Fprintln(stderr, invalid(err.Error()))
				return 2
			case http.StatusNotFound:
				fmt.Fprintln(stderr, "NOT_FOUND:", err)
				return 3
			}
		}
		fmt.Fprintln(stderr, "REQUEST_FAILED:", err)
		return 1
	}
	return 0
}
