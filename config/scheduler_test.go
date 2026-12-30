package config

import (
	"os"
	"strings"
	"testing"
	"time"
)

func TestSchedulerConfig(t *testing.T) {
	cfg, err := LoadScheduler("scheduler.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.ResourcePools) != 3 || len(cfg.SchedulingGroups) != 6 || cfg.SchedulingGroups[2].ID != "scratch-rescan" || cfg.ResourcePools[1].Window != 24*time.Hour ||
		cfg.SchedulingGroups[1].Name != "scratch-refresh" || *cfg.SchedulingGroups[1].AgingAfter != time.Minute ||
		cfg.TaskTypes["scratch.project.metadata.v1"].DefaultUsage["worker_ms"] != 240 || cfg.ReadyQueue.Enabled || cfg.ReadyQueue.LowWatermark != 2000 || cfg.ReadyQueue.TargetWatermark != 5000 || cfg.ReadyQueue.BatchSize != 256 || cfg.ReadyQueue.MaxSize != 10000 {
		t.Fatal(cfg)
	}
	path := writeConfig(t, t.TempDir(), "minimal.yaml", `scheduler:
  scheduling_groups: [{id: "g", weight: 1, max_concurrency: 1}]
  resource_pools:
    - {id: "w", resource: worker_ms, mode: window, unit: ms, capacity: 1000, scope_id: site, window: 1h}
    - {id: "d", resource: download_bytes, mode: window, unit: byte, capacity: 1000, scope_id: site, window: 1h}
`)
	minimal, err := LoadScheduler(path)
	if err != nil || minimal.Estimator.Alpha != 0.2 || minimal.Estimator.RatioMax != 4 ||
		minimal.DispatchDelayGuardMS != 0 || minimal.EmergencyRatio != 0.05 || minimal.FairnessWindow != 24*time.Hour ||
		minimal.UrgentSlackMS != 5000 || minimal.EmergencyCredit != 1 || minimal.EmergencyCreditLimit != 19 {
		t.Fatal(minimal, err)
	}
}

func TestSchedulerRejectsInvalidSettings(t *testing.T) {
	raw, err := os.ReadFile("scheduler.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for old, replacement := range map[string]string{
		"task_type: scratch.project.metadata.v1": "task_type: unknown",
		"weight: 40":                             "weight: 0",
		"max_concurrency: 8":                     "max_concurrency: 1.5",
		"queue_capacity: 1000":                   "queue_capacity: 0",
		"aging_after: 60s":                       "aging_after: null",
		"id: scratch-refresh":                    "id: scratch-discovery",
		"id: scratch-daily":                      "id: scratch-rps",
		"dispatch_delay_guard_ms: 0":             "dispatch_delay_guard_ms: -1",
		"emergency_ratio: 0.05":                  "emergency_ratio: 1",
		"emergency_credit: 1":                    "emergency_credit: 20",
		"emergency_credit_limit: 19":             "emergency_credit_limit: 1.5",
		"urgent_slack_ms: 5000":                  "urgent_slack_ms: -1",
		"alpha: 0.2":                             "alpha: .nan",
		"ratio_min: 0.25":                        "ratio_min: 2",
		"ratio_max: 4":                           "ratio_max: .inf",
		"mode: rate":                             "mode: unknown",
		"unit: request_per_second":               "unit: request",
		"window: 24h # 计量":                       "window: 0s # 计量",
		"http_requests: 1":                       "cpu_millis: 10",
		"worker_ms: 240":                         "worker_ms: 0.5",
		"default_duration_ms: 500":               "default_duration_ms: -1",
		"low_watermark: 2000":                    "low_watermark: -1",
		"target_watermark: 5000":                 "target_watermark: 1000",
		"batch_size: 256":                        "batch_size: 0",
		"max_size: 10000":                        "max_size: 100",
		"[scratch-rps,":                          "[missing,",
		"scheduler:":                             "scheduler:\n  extra: true",
	} {
		doc := strings.Replace(string(raw), old, replacement, 1)
		if doc == string(raw) {
			t.Fatalf("missing example setting %s", old)
		}
		if _, err := LoadScheduler(writeConfig(t, t.TempDir(), "bad.yaml", doc)); err == nil {
			t.Errorf("accepted %s", replacement)
		}
	}
}

func TestSchedulerRejectsMergeKeys(t *testing.T) {
	for _, doc := range []string{
		`scheduler:
  scheduling_groups:
    - id: g
      weight: 1
      <<: {max_concurrency: 1.5}`,
		`scheduler:
  scheduling_groups: [{id: g, weight: 1, max_concurrency: 1, <<: {max_concurrency: 1.5}}]`,
		`<<: {scheduler: {scheduling_groups: [{id: g, weight: 1, max_concurrency: 1.5}]}}`,
	} {
		if cfg, err := LoadScheduler(writeConfig(t, t.TempDir(), "bad.yaml", doc)); err == nil {
			t.Errorf("accepted YAML merge: %+v", cfg.SchedulingGroups)
		}
	}
}

func TestSchedulerExecutorEndpoints(t *testing.T) {
	const doc = `scheduler:
  executors:
    - {id: a, endpoint: https://Executor.example/, token_env: A}
    - {id: b, endpoint: https://other.example, token_env: B}
  scheduling_groups: [{id: g, weight: 1, max_concurrency: 1}]
`
	load := func(raw string) (SchedulerConfig, error) {
		return LoadScheduler(writeConfig(t, t.TempDir(), "nodes.yaml", raw))
	}
	cfg, err := load(doc)
	if err != nil || len(cfg.Executors) != 2 || cfg.Executors[0].Endpoint != "https://Executor.example" {
		t.Fatal(cfg.Executors, err)
	}
	for _, tc := range [][2]string{
		{"id: b", "id: a"}, {"token_env: B", "token_env: ''"},
		{"other.example", "executor.example"}, {"other.example", "other.example/path"},
		{"https://other.example", "'http://['"},
	} {
		if _, err := load(strings.Replace(doc, tc[0], tc[1], 1)); err == nil || !strings.Contains(err.Error(), "executor") {
			t.Errorf("无效节点配置 %q 返回 %v", tc[1], err)
		}
	}
}
