package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

var endpoints = []string{"metadata", "project_file", "asset", "asset_backup", "thumbnail", "control"}
var assetName = regexp.MustCompile(`^[a-f0-9]{32}\.[a-z0-9]{1,16}$`)

type sample struct {
	At       time.Time
	Endpoint string
	Status   int
	Millis   int64
	Bytes    int64
	OK       bool
}
type stats struct {
	Count, Errors int
	P50, P95      int64
}
type report struct {
	MaxRPS    float64
	P95Millis map[string][]int64
	Hourly    map[string][]stats
}

func summarize(rows []sample, rps float64) (report, error) {
	out := report{rps, map[string][]int64{}, map[string][]stats{}}
	for _, k := range endpoints {
		var values [24][]int64
		hours := make([]stats, 24)
		for _, s := range rows {
			if s.Endpoint != k {
				continue
			}
			h := s.At.UTC().Hour()
			hours[h].Count++
			if s.OK {
				values[h] = append(values[h], s.Millis)
			} else {
				hours[h].Errors++
			}
		}
		hourly := make([]int64, 24)
		for h, v := range values {
			if len(v) == 0 {
				return report{}, fmt.Errorf("%s 缺少 UTC %02d 时成功样本", k, h)
			}
			slices.Sort(v)
			hours[h].P50 = v[(len(v)-1)/2]
			hours[h].P95 = v[len(v)-1-len(v)/20]
			hourly[h] = max(1, hours[h].P95)
		}
		out.Hourly[k] = hours
		if k != "control" {
			out.P95Millis[k] = hourly
		}
	}
	return out, nil
}

type probe struct {
	client   *http.Client
	log      *json.Encoder
	contact  string
	interval time.Duration
	next     time.Time
}

func (p *probe) get(ctx context.Context, k, address string, keep bool) ([]byte, error) {
	timer := time.NewTimer(time.Until(p.next))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
	}
	req, err := http.NewRequestWithContext(ctx, "GET", address, nil)
	if err != nil {
		return nil, errors.New("无效探测地址")
	}
	agent := "rescratch-baseline"
	if p.contact != "" {
		agent += " (" + p.contact + ")"
	}
	req.Header.Set("User-Agent", agent)
	start := time.Now()
	interval := p.interval
	// REST API 的总配额不代表素材、原件和缩略图服务也有相同配额。
	if k != "metadata" {
		interval = max(interval, time.Second)
	}
	p.next = start.Add(interval)
	s := sample{At: start.UTC(), Endpoint: k}
	resp, err := p.client.Do(req)
	var body bytes.Buffer
	if err == nil {
		defer resp.Body.Close()
		s.Status = resp.StatusCode
		var dst io.Writer = io.Discard
		if keep {
			dst = &body
		}
		s.Bytes, err = io.Copy(dst, io.LimitReader(resp.Body, 32<<20+1))
		s.OK = err == nil && s.Bytes <= 32<<20 && s.Status == 200
		if s.Status == 429 || s.Status == 503 {
			until := time.Now().Add(time.Minute)
			value := resp.Header.Get("Retry-After")
			if seconds, e := strconv.ParseUint(value, 10, 32); e == nil {
				until = time.Now().Add(time.Duration(seconds) * time.Second)
			} else if date, e := http.ParseTime(value); e == nil {
				until = date
			}
			if until.After(p.next) {
				p.next = until
			}
		}
	}
	// 仅落盘耗时、状态与字节数。带令牌的请求 URL 和响应正文留在内存。
	s.Millis = max(1, time.Since(start).Milliseconds())
	if err := p.log.Encode(s); err != nil {
		return nil, err
	}
	if !s.OK {
		return nil, nil
	}
	return body.Bytes(), nil
}

func (p *probe) cycle(ctx context.Context, id, control string) error {
	b, err := p.get(ctx, "control", control, false)
	if err != nil {
		return err
	}
	b, err = p.get(ctx, "metadata", "https://api.scratch.mit.edu/projects/"+id, true)
	if err != nil {
		return err
	}
	var meta struct {
		ID     int64
		Public bool
		Token  string `json:"project_token"`
	}
	if json.Unmarshal(b, &meta) != nil || !meta.Public || strconv.FormatInt(meta.ID, 10) != id {
		return nil
	}
	if _, err = p.get(ctx, "thumbnail", "https://uploads.scratch.mit.edu/get_image/project/"+id+"_480x360.png", false); err != nil {
		return err
	}
	b, err = p.get(ctx, "project_file", "https://projects.scratch.mit.edu/"+id+"?token="+url.QueryEscape(meta.Token), true)
	if err != nil {
		return err
	}
	var src struct {
		Targets []struct {
			Costumes []struct {
				MD5Ext string `json:"md5ext"`
			}
		}
	}
	if json.Unmarshal(b, &src) != nil {
		return nil
	}
	for _, t := range src.Targets {
		for _, c := range t.Costumes {
			if !assetName.MatchString(c.MD5Ext) {
				continue
			}
			for i, host := range []string{"assets.scratch.mit.edu", "cdn.assets.scratch.mit.edu"} {
				if _, err = p.get(ctx, endpoints[2+i], "https://"+host+"/internalapi/asset/"+c.MD5Ext+"/get/", false); err != nil {
					return err
				}
			}
			return nil
		}
	}
	return nil
}

func run(ctx context.Context) error {
	manifest := flag.String("manifest", "config/m1-project-ids.txt", "作品清单")
	contact := flag.String("contact", os.Getenv("RESCRATCH_CONTACT"), "公开联系方式")
	logPath := flag.String("samples", "baseline-samples.jsonl", "追加脱敏样本")
	output := flag.String("out", "measured-baseline.json", "完整测量结果")
	control := flag.String("control", "https://example.com/", "独立 HTTPS 对照地址")
	rps := flag.Float64("rps", 0.2, "全局探测速率上限")
	flag.Parse()
	if *rps <= 0 || *rps > 10 || math.IsNaN(*rps) || *rps < 0.001 || strings.ContainsAny(*contact, "\r\n") {
		return errors.New("联系方式含非法字符或探测速率超出 0.001 至 10")
	}
	u, err := url.Parse(*control)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil {
		return errors.New("需要 HTTPS 对照地址")
	}
	data, err := os.ReadFile(*manifest)
	if err != nil {
		return err
	}
	ids := strings.Fields(string(data))
	if len(ids) == 0 {
		return errors.New("清单为空")
	}
	for _, id := range ids {
		n, err := strconv.ParseInt(id, 10, 64)
		if err != nil || n <= 0 || strconv.FormatInt(n, 10) != id {
			return errors.New("清单含无效作品 ID")
		}
	}
	f, err := os.OpenFile(*logPath, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	p := probe{client: &http.Client{Timeout: 30 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, log: json.NewEncoder(f), contact: *contact, interval: time.Duration(float64(time.Second) / *rps)}
	for i := 0; ; i++ {
		if i%6 == 0 {
			if _, err = f.Seek(0, 0); err != nil {
				return err
			}
			var rows []sample
			scan := bufio.NewScanner(f)
			for scan.Scan() {
				var s sample
				if err = json.Unmarshal(scan.Bytes(), &s); err != nil {
					return err
				}
				rows = append(rows, s)
			}
			if err = scan.Err(); err != nil {
				return err
			}
			if len(rows) > 0 && rows[len(rows)-1].At.Sub(rows[0].At) >= 24*time.Hour {
				if result, e := summarize(rows, *rps); e == nil {
					b, e := json.MarshalIndent(result, "", "  ")
					if e != nil {
						return e
					}
					return os.WriteFile(*output, b, 0600)
				}
			}
		}
		if err = p.cycle(ctx, ids[i%len(ids)], *control); err != nil {
			return err
		}
		timer := time.NewTimer(time.Minute)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
