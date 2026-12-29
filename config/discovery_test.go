package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDiscoveryGrantsRevokeLegacySchedulerColumnPrivileges(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("discovery-grants.sql"))
	if err != nil {
		t.Fatal(err)
	}
	sql := string(raw)
	for _, want := range []string{
		"REVOKE SELECT (id, name, weight, billing_resource, fairness_window_ms,",
		"updated_at) ON scheduler.scheduling_groups FROM rescratch_discovery;",
		"REVOKE SELECT (id, revision, default_duration_ms, default_usage, resource_pool_ids,",
		"ON scheduler.task_types FROM rescratch_discovery;",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("discovery-grants.sql missing %q", want)
		}
	}
}

func TestDiscoveryConfiguration(t *testing.T) {
	const good = "executor: {url: http://127.0.0.1:8091, token_env: EXECUTOR_TOKEN}\narchive: {url: http://127.0.0.1:8092, token_env: ARCHIVE_TOKEN}\ndiscovery: {enabled: true, start_id: 1, end_id: 2001, batch_size: 1000}"
	cfg, err := LoadDiscovery(writeConfig(t, t.TempDir(), "discovery.yaml", good))
	if err != nil {
		t.Fatal(err)
	}
	if !*cfg.Discovery.Enabled || cfg.Discovery.ColdStart.InitialHitRate != .2 || cfg.Discovery.ColdStart.Comments.SaveRate != .9 {
		t.Fatalf("defaults: %+v", cfg.Discovery)
	}
	batched, err := LoadDiscovery(writeConfig(t, t.TempDir(), "batch.yaml", strings.Replace(good, "batch_size: 1000", "batch_size: 2000, batches: {rescan: 2000, refresh: 1000, comments: 500, archive: 128, repair: 64}", 1)))
	if err != nil || batched.Discovery.Batches != (DiscoveryBatches{2000, 1000, 500, 128, 64}) {
		t.Fatal(batched, err)
	}
	for _, tc := range []struct{ old, new string }{
		{"batch_size: 1000", "batch_size: 1000, batches: {archive: 513}"},
		{"batch_size: 1000", "batch_size: 1000, batches: {refresh: 1.5}"},
		{"batch_size: 1000", "batch_size: 1000, batches: {comments: -1}"},
		{"http://127.0.0.1:8091", "http://user@localhost:8091"},
		{"http://127.0.0.1:8092", "/relative"},
		{"ARCHIVE_TOKEN", "''"},
		{
			"enabled: true, ",
			"",
		},
		{
			"enabled: true",
			"enabled: null",
		},
		{
			"start_id: 1",
			"start_id: 1.5",
		},
		{
			"end_id: 2001",
			"end_id: 0",
		},
		{
			"batch_size: 1000",
			"batch_size: 0",
		},
		{
			"batch_size: 1000",
			"batch_size: 2.5",
		},
		{
			"batch_size: 1000",
			"batch_size: 1000, track_task_types: [scratch.project.metadata.v1, scratch.project.metadata.v1]",
		},
		{
			"batch_size: 1000",
			"batch_size: 1000, track_task_types: [scratch.asset.repair.v1]",
		},
		{
			"batch_size: 1000",
			"batch_size: 1000, cold_start: {discovery: .nan}",
		},
		{
			"batch_size: 1000",
			"batch_size: 1000, track_task_types: [null]",
		},
	} {
		input := strings.Replace(good, tc.old, tc.new, 1)
		if _, err := LoadDiscovery(writeConfig(t, t.TempDir(), "discovery.yaml", input)); err == nil {
			t.Fatalf("accepted %s", input)
		}
	}
	zero := strings.Replace(good, "batch_size: 1000", "batch_size: 1000, cold_start: {discovery: 0}", 1)
	cfg, err = LoadDiscovery(writeConfig(t, t.TempDir(), "zero.yaml", zero))
	if err != nil || cfg.Discovery.ColdStart.InitialHitRate != 0 {
		t.Fatalf("explicit zero: %v", err)
	}
}

func TestDiscoveryDatabaseIsolation(t *testing.T) {
	for _, path := range []string{"rescratch-discovery.example.yaml", writeConfig(t, t.TempDir(), "default.yaml", "discovery: {enabled: true, start_id: 1, end_id: 1, batch_size: 1000000}")} {
		cfg, err := LoadDiscovery(path)
		if err != nil || cfg.Database.Name != "rescratch_discovery_test" {
			t.Fatal(path, cfg.Database.Name, err)
		}
	}
}

func TestDiscoveryRejectsSchedulerSettings(t *testing.T) {
	path := writeConfig(t, t.TempDir(), "discovery.yaml", `scheduler:
  config_path: scheduler.example.yaml
discovery: {enabled: true, start_id: 1, end_id: 3, batch_size: 2}
`)
	if _, err := LoadDiscovery(path); err == nil {
		t.Fatal("accepted Scheduler configuration in Discovery")
	}
}

func TestDiscoveryRequiresRuntimeEndpoints(t *testing.T) {
	for _, raw := range []string{
		"archive: {url: 'not a URL', token_env: ARCHIVE_TOKEN}",
		"archive: {url: 'http://archive.internal:8092', token_env: ARCHIVE_TOKEN}",
		"archive: {url: 'https://archive.example/base', token_env: ARCHIVE_TOKEN}",
		"executor: {url: http://127.0.0.1:8091, token_env: ''}",
	} {
		path := writeConfig(t, t.TempDir(), "discovery.yaml", raw+"\ndiscovery: {enabled: true, start_id: 1, end_id: 3, batch_size: 2}\n")
		if _, err := LoadDiscovery(path); err == nil {
			t.Fatalf("accepted incomplete runtime endpoints: %s", raw)
		}
	}
}
