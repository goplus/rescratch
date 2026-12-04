package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/collection"
	"github.com/goplus/rescratch/internal/storage"
	_ "github.com/lib/pq"
)

type baselineConfig struct {
	MaxRPS    float64
	P95Millis collection.HourlyBaseline
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, &http.Client{Timeout: 60 * time.Second}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, output io.Writer, client *http.Client) error {
	flags := flag.NewFlagSet("rescratch-collect", flag.ContinueOnError)
	manifest := flags.String("manifest", "config/m1-project-ids.txt", "固定清单")
	checksum := flags.String("checksum", "config/m1-project-ids.sha256", "清单 SHA-256 文件")
	baseline := flags.String("baseline", "", "已评审的每小时响应基线 JSON")
	resume := flags.String("resume", "", "原轮次 UUID")
	pauseOnRateLimit := flags.Bool("pause-on-429", false, "收到首个 HTTP 429 时暂停整轮")
	workers := flags.Int("workers", 1, "新轮次的 Worker 数量")
	storageURL := flags.String("storage-url", "", "Storage HTTPS 服务地址")
	local := flags.String("thumbnail-dir", "", "缩略图的本地对象目录")
	bucket := flags.String("kodo-bucket", "", "缩略图 Kodo 桶")
	region := flags.String("kodo-region", "", "Kodo 区域")
	prefix := flags.String("kodo-prefix", "", "Kodo 对象前缀")
	contact := flags.String("contact", "", "采集请求 User-Agent 的联系信息")
	if err := flags.Parse(args); err != nil {
		return err
	}
	u, err := url.Parse(*storageURL)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("需要有效的 Storage HTTPS 地址")
	}
	token := os.Getenv("RESCRATCH_STORAGE_TOKEN")
	dsn := os.Getenv("RESCRATCH_DATABASE_URL")
	if dsn == "" || token == "" || strings.TrimSpace(*contact) == "" || strings.ContainsAny(*contact, "\r\n") || (*local == "") == (*bucket == "") || *workers < 1 || *workers > 2147483647 {
		return errors.New("请核对数据库、Storage 令牌、联系方式、对象后端及 worker 参数")
	}
	raw, err := os.ReadFile(*manifest)
	if err != nil {
		return err
	}
	sum, err := os.ReadFile(*checksum)
	if err != nil {
		return err
	}
	fields := strings.Fields(string(sum))
	if len(fields) == 0 {
		return errors.New("清单摘要为空")
	}
	input, err := os.ReadFile(*baseline)
	if err != nil {
		return err
	}
	var cfg baselineConfig
	if err = json.Unmarshal(input, &cfg); err != nil {
		return errors.New("无效的基线 JSON")
	}
	gate, err := collection.NewBaselineGate(cfg.MaxRPS, cfg.P95Millis)
	if err != nil {
		return err
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return errors.New("数据库连接配置无效")
	}
	defer db.Close()
	if err = db.PingContext(ctx); err != nil {
		return errors.New("无法连接采集数据库")
	}
	pg := collection.Postgres{DB: db}
	snapshots := storage.NewSnapshots(db)
	var objects *storage.Objects
	if *local != "" {
		objects, err = storage.OpenLocalObjects(snapshots, *local)
	} else {
		objects, err = storage.OpenKodoObjects(snapshots, storage.KodoConfig{Bucket: *bucket, Region: *region, Prefix: *prefix}, os.Getenv("QINIU_ACCESS_KEY"), os.Getenv("QINIU_SECRET_KEY"))
	}
	if err != nil {
		return err
	}
	defer objects.Close()

	archive := collection.HTTPArchive{Client: client, BaseURL: *storageURL, Token: token, MaxObjectBytes: 128 << 20}
	collector := collection.Collector{Archive: archive, Snapshots: &collection.SnapshotPublisher{Postgres: pg, Archive: archive}, MetadataTTL: time.Minute,
		PutThumbnail: func(ctx context.Context, o collection.Object, b []byte) error {
			return objects.PutThumbnail(ctx, o.SHA256, b)
		},
		Scratch: collection.Scratch{Client: client, Gate: gate, PauseOnRateLimit: *pauseOnRateLimit, UserAgent: "rescratch (" + *contact + ")", Audit: pg.Audit, Attempts: 3, Backoff: time.Second, MaxBytes: 128 << 20,
			MetadataURL: "https://api.scratch.mit.edu/projects", ProjectURL: "https://projects.scratch.mit.edu", AssetURL: "https://assets.scratch.mit.edu/internalapi/asset", BackupURL: "https://cdn.assets.scratch.mit.edu/internalapi/asset", ThumbnailURL: "https://uploads.scratch.mit.edu/get_image/project"}}
	if *resume != "" {
		id, err := uuid.Parse(*resume)
		if err != nil {
			return errors.New("无效的轮次 UUID")
		}
		var effective, originalLimit float64
		err = db.QueryRowContext(ctx, `SELECT worker_count,requested_rps,LEAST(requested_rps,COALESCE((SELECT (e->>'new_rps')::float8 FROM jsonb_array_elements(control_events) WITH ORDINALITY AS x(e,n) WHERE (e->>'new_rps')::float8>0 ORDER BY n DESC LIMIT 1),requested_rps)) FROM mirror.collection_runs WHERE run_id=$1`, id).Scan(workers, &originalLimit, &effective)
		if err != nil {
			return err
		}
		gate, err = collection.NewBaselineGate(min(cfg.MaxRPS, originalLimit), cfg.P95Millis)
		if err != nil {
			return err
		}
		collector.Scratch.Gate = gate
		if err := gate.RestoreRate(effective); err != nil {
			return err
		}
		return collector.ResumeRound(ctx, pg, id, *workers, *workers, raw)
	}
	id, err := pg.Start(ctx, *manifest, raw, fields[0], cfg.MaxRPS, int32(*workers))
	if err != nil {
		return err
	}
	// 先输出轮次标识，即使随后被中断也能用同一标识续跑。
	fmt.Fprintln(output, id)
	return collector.RunRound(ctx, pg, id, *workers, *workers)
}
