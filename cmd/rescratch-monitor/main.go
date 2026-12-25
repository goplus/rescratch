// Command rescratch-monitor 提供独立的本地监控趋势页面。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"github.com/goplus/rescratch/internal/monitor"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

func main() {
	listen := flag.String("listen", ":19661", "监控监听地址")
	data := flag.String("data", "monitor-samples.json", "本地快照文件")
	targets := flag.String("targets", "", "以逗号分隔的服务快照地址")
	flag.Parse()
	store, err := monitor.NewFileStore(*data)
	if err != nil {
		panic(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *targets != "" {
		go poll(ctx, store, strings.Split(*targets, ","))
	}
	srv := &http.Server{Addr: *listen, Handler: monitor.Handler(store)}
	go func() { <-ctx.Done(); _ = srv.Shutdown(context.Background()) }()
	slog.Info("monitor listening", "address", *listen)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		panic(err)
	}
}
func poll(ctx context.Context, store *monitor.FileStore, targets []string) {
	client := &http.Client{Timeout: 3 * time.Second}
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			for _, target := range targets {
				target = strings.TrimSpace(target)
				if target == "" {
					continue
				}
				v := monitor.Sample{Service: target, At: time.Now().UTC(), Metrics: map[string]float64{}, Available: false}
				req, e := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(target, "/")+"/internal/monitor/snapshot", nil)
				if e == nil {
					resp, e := client.Do(req)
					if e == nil {
						defer resp.Body.Close()
						if resp.StatusCode == 200 {
							v.Available = true
							_ = json.NewDecoder(resp.Body).Decode(&v.Metrics)
						} else {
							v.Error = resp.Status
						}
					} else {
						v.Error = e.Error()
					}
				}
				if e := store.Add(v); e != nil {
					slog.Error("monitor sample failed", "error", e)
				}
			}
		}
	}
}
