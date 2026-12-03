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
查询归档中的版本切换历史，按最近观察时间排序。

  --date YYYY-MM-DD    列出 UTC 当日全部记录
  --limit N           只取一页，最多 N 条（1–200，默认每页 50）
  --marker TOKEN      从上一页返回的游标继续
  --json              以 JSON 输出完整版本 ID
  --api-url URL       服务地址（默认 http://127.0.0.1:8080）
  -h, --help          显示帮助

示例：
  rescratch log 100
  rescratch log 100 --date 2026-12-02 --json
  rescratch log 100 --limit 1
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
	if args[0] != "log" {
		return invalid("未知命令，请运行 rescratch --help")
	}
	flags := pflag.NewFlagSet("log", pflag.ContinueOnError)
	flags.SetOutput(io.Discard)
	date := flags.String("date", "", "")
	limit := flags.Int("limit", 50, "")
	marker := flags.String("marker", "", "")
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
	if flags.NArg() != 1 {
		return invalid("log 需要一个作品 ID，示例：rescratch log 100")
	}
	id, err := strconv.ParseInt(flags.Arg(0), 10, 64)
	if err != nil || id <= 0 || strings.HasPrefix(flags.Arg(0), "+") {
		return invalid("作品 ID 必须是正整数")
	}
	if *limit < 1 || *limit > 200 {
		return invalid("--limit 范围为 1–200")
	}
	if flags.Changed("date") {
		if _, err := time.Parse(time.DateOnly, *date); err != nil {
			return invalid("--date 请使用 YYYY-MM-DD")
		}
	}
	endpoint, err := url.Parse(*address)
	if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return invalid("--api-url 需要 HTTP 或 HTTPS 服务地址")
	}
	endpoint = endpoint.JoinPath("api/v1/projects", strconv.FormatInt(id, 10), "versions")
	client := &http.Client{Timeout: 15 * time.Second}
	page, err := loadHistory(ctx, client, endpoint, *date, *limit, *marker, *date != "" && !flags.Changed("limit"))
	if err != nil {
		return err
	}
	return printHistory(out, page, *asJSON)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:], os.Stdout)
	stop()
	if err != nil {
		var failure *cliError
		if errors.As(err, &failure) {
			fmt.Fprintln(os.Stderr, failure)
			os.Exit(failure.exit)
		}
		fmt.Fprintln(os.Stderr, "REQUEST_FAILED:", err)
		os.Exit(1)
	}
}
