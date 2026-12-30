package config

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestExampleConfigs(t *testing.T) {
	archive, err := LoadArchive("rescratch-archive.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	wantArchive := DefaultArchive()

	wantArchive.Storage.Kodo.Bucket = "example-archive"
	wantArchive.Storage.Kodo.Region = "na0"
	wantArchive.Storage.Kodo.Prefix = "rescratch"
	wantArchive.Storage.Kodo.HashDomain = "https://archive.example.invalid"
	if !reflect.DeepEqual(archive, wantArchive) {
		t.Fatal("archive example and defaults differ")
	}
	web, err := LoadWeb("rescratch-web.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(web, DefaultWeb()) {
		t.Fatal("web example and defaults differ")
	}
	executor, err := LoadExecutor("rescratch-executor.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(executor, DefaultExecutor()) {
		t.Fatal("executor example and defaults differ")
	}
	discovery, err := LoadDiscovery("rescratch-discovery.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	wantDiscovery, err := LoadDiscovery(writeConfig(t, t.TempDir(), "required.yaml", `discovery:
  enabled: true
  start_id: 1453069437
  end_id: 1454069436
  batch_size: 2000
  batches: {rescan: 2000, refresh: 1000, comments: 500, archive: 128, repair: 64}
  track_task_types: [scratch.project.metadata.v1, scratch.project.archive.v1, scratch.comments.page.v1]
`))
	if err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(discovery, wantDiscovery) {
		t.Fatalf("discovery example and defaults differ: got=%+v want=%+v", discovery, wantDiscovery)
	}
}

func TestExecutorExampleConfig(t *testing.T) {
	cfg, err := LoadExecutor("rescratch-executor.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	want := DefaultExecutor()
	if cfg.Database.User != "rescratch_sync" || cfg.Server.Listen != "127.0.0.1:8091" ||
		cfg.Database.PasswordEnv != "RESCRATCH_EXECUTOR_DATABASE_PASSWORD" ||
		cfg.Auth.ScheduleTokenEnv != "RESCRATCH_EXECUTOR_CORE_TOKEN" ||
		cfg.Auth.ReaderTokenEnv != "RESCRATCH_EXECUTOR_READ_TOKEN" {
		t.Fatalf("执行器默认账号、端口或凭据变量名与部署约定不符: %+v", cfg)
	}
	if !reflect.DeepEqual(cfg, want) {
		t.Fatalf("执行器示例与默认配置不同\n实际: %#v\n预期: %#v", cfg, want)
	}
}

func TestExecutorConfig(t *testing.T) {
	dir := t.TempDir()
	path := writeConfig(t, dir, "executor.yaml", "database:\n  ssl_mode: verify-full\n  ssl_root_cert: certs/ca.pem\n")
	got, err := LoadExecutor(path)
	want := DefaultExecutor()
	want.Database.SSLMode = "verify-full"
	want.Database.SSLRootCert = filepath.Join(dir, "certs", "ca.pem")
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("加载部分配置后证书路径或默认值有误: %#v, %v", got, err)
	}
	for _, data := range []string{"unknown_key: true\n", "server:\n  listen: 0.0.0.0:8091\n"} {
		if _, err := LoadExecutor(writeConfig(t, dir, "invalid.yaml", data)); err == nil {
			t.Errorf("错误接受了无效的执行器配置 %q", data)
		}
	}
}

func TestServiceOverridesAndRelativePaths(t *testing.T) {
	dir := t.TempDir()
	archivePath := writeConfig(t, dir, "archive.yaml", `database:
  host: db.example.test
  port: 5433
  ssl_mode: verify-full
  ssl_root_cert: certs/archive-ca.pem
  connect_timeout: 750ms
  max_open_conns: 3
  max_idle_conns: 0
  conn_max_lifetime: 0s
  conn_max_idle_time: 1m
storage:
  kodo: {bucket: example, region: na0, prefix: objects, hash_domain: "https://archive.example.invalid"}
`)
	archive, err := LoadArchive(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if archive.Database.Host != "db.example.test" || archive.Database.Port != 5433 ||
		archive.Database.ConnectTimeout != 750*time.Millisecond || archive.Database.MaxIdleConns != 0 ||
		archive.Database.ConnMaxLifetime != 0 || archive.Database.ConnMaxIdleTime != time.Minute ||
		archive.Database.SSLRootCert != filepath.Join(dir, "certs", "archive-ca.pem") ||
		archive.Storage.Kodo.Prefix != "objects" {
		t.Fatal("archive overrides or relative certificate path were not preserved")
	}

	webPath := writeConfig(t, dir, "web.yaml", `database:
  ssl_mode: verify-ca
  ssl_root_cert: certs/web-ca.pem
fixture:
  path: fixtures/projects.json
`)
	web, err := LoadWeb(webPath)
	if err != nil {
		t.Fatal(err)
	}
	if web.Fixture.Path != filepath.Join(dir, "fixtures/projects.json") ||
		web.Database.SSLRootCert != filepath.Join(dir, "certs", "web-ca.pem") {
		t.Fatalf("web paths = fixture %q, certificate %q", web.Fixture.Path, web.Database.SSLRootCert)
	}

	executorPath := writeConfig(t, dir, "executor.yaml", `collection:
  workers: 4
  metadata_workers: 3
  asset_workers: 12
  requests_per_second: 1.5
  project_time_budget: 30m
database:
  ssl_mode: verify-full
  ssl_root_cert: certs/executor-ca.pem
  max_open_conns: 27
`)
	executor, err := LoadExecutor(executorPath)
	if err != nil {
		t.Fatal(err)
	}
	if executor.Collection.Workers != 4 || executor.Collection.RequestsPerSecond != 1.5 ||
		executor.Collection.ProjectTimeBudget != 30*time.Minute ||
		executor.Database.SSLRootCert != filepath.Join(dir, "certs", "executor-ca.pem") {
		t.Fatal("executor collection overrides were not preserved")
	}
}

func TestServiceSchemasAreStrict(t *testing.T) {
	tests := []struct {
		name, input, want string
		load              func(string) error
	}{
		{"archive rejects Web", "web: {}", "line 1: unknown field web", loadArchiveError},
		{"web rejects storage", "storage: {driver: local}", "line 1: unknown field storage", loadWebError},
		{"executor rejects archive auth", "auth: {publisher_token_env: SECRET}", "unknown field publisher_token_env", loadExecutorError},
		{"empty", "", "must not be empty", loadWebError},
		{"null document", "null", "must be a mapping", loadWebError},
		{"unknown field", "database: {porrt: 5432}", "line 1: unknown field porrt", loadWebError},
		{"duplicate key", "database: {port: 5432, port: 5433}", "duplicate mapping key", loadWebError},
		{"multiple documents", "database: {}\n---\ndatabase: {}\n", "exactly one", loadWebError},
		{"null section", "database: null", "database must not be null", loadWebError},
		{"inline password", "database: {password: secret-inline}", "unknown field password", loadWebError},
		{"fractional port", "database: {port: 5432.5}", "must be an integer", loadWebError},
		{"fractional workers", "collection: {workers: 1.5}", "must be an integer", loadExecutorError},
		{"removed project limit", "collection: {max_projects_per_run: 1000}", "unknown field max_projects_per_run", loadExecutorError},
		{"public archive bind", "server: {listen: '0.0.0.0:8092'}", "loopback", loadArchiveError},
		{"unsupported Executor archive protocol", "archive: {url: 'ftp://127.0.0.1:8092'}", "HTTP or HTTPS", loadExecutorError},
		{"bad rate", "collection: {requests_per_second: 0}", "finite and positive", loadExecutorError},
		{"NaN rate", "collection: {requests_per_second: .nan}", "finite and positive", loadExecutorError},
		{"undersized Executor pool", "database: {max_open_conns: 19}", "at least 20", loadExecutorError},
		{"cross-service token", "auth: {reader_token_env: ''}", "must not be empty", loadExecutorError},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := writeConfig(t, t.TempDir(), "config.yaml", tc.input)
			err := tc.load(path)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
			if strings.Contains(err.Error(), "secret-inline") {
				t.Fatal("error exposed a configuration value")
			}
		})
	}
}

func TestPasswordEnvironment(t *testing.T) {
	db := DefaultWeb().Database
	db.PasswordEnv = "RESCRATCH_CONFIG_TEST_PASSWORD"
	t.Setenv(db.PasswordEnv, "test-password")
	value, err := db.Password()
	if err != nil || value != "test-password" {
		t.Fatal("password environment variable was not resolved")
	}
	t.Setenv(db.PasswordEnv, "")
	if value, err := db.Password(); err != nil || value != "" {
		t.Fatal("explicit empty password should be preserved")
	}
	db.PasswordEnv = "RESCRATCH_CONFIG_TEST_PASSWORD_UNSET"
	if err := os.Unsetenv(db.PasswordEnv); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Password(); err == nil {
		t.Fatal("missing password environment variable must fail")
	}
}

func TestWebEndpointValidation(t *testing.T) {
	for _, tc := range []struct {
		name, archive, web, content, want string
	}{
		{"invalid archive", "https://[", "127.0.0.1:8080", "", "archive.url"},
		{"relative archive URL", "127.0.0.1:8092", "127.0.0.1:8080", "", "archive.url"},
		{"archive URL without host", "https:///archive", "127.0.0.1:8080", "", "archive.url"},
		{"unsupported archive protocol", "ftp://archive.example", "127.0.0.1:8080", "", "archive.url"},
		{"non-local HTTP archive", "http://archive.example", "127.0.0.1:8080", "", ""},
		{"private HTTP archive", "http://10.0.0.10:8092", "127.0.0.1:8080", "", ""},
		{"HTTPS archive", "https://archive.example", "127.0.0.1:8080", "", ""},
		{"uppercase localhost archive", "http://LOCALHOST:8092", "127.0.0.1:8080", "", ""},
		{"archive overlaps Web", "http://localhost:8080", "127.0.0.1:8080", "", "must differ"},
		{"content overlaps Web", "http://127.0.0.1:8092", "127.0.0.1:8080", "localhost:8080", "overlaps"},
		{"content overlaps archive", "http://localhost:8082", "127.0.0.1:8080", "127.0.0.1:8082", "must differ"},
		{"valid", "http://127.0.0.1:8092", "0.0.0.0:8080", "127.0.0.1:8082", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultWeb()
			cfg.Archive.URL, cfg.Server.Listen, cfg.Server.ContentListen = tc.archive, tc.web, tc.content
			err := cfg.Validate()
			if tc.want == "" && err != nil {
				t.Fatal(err)
			}
			if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestListenPortZero(t *testing.T) {
	archive := DefaultArchive()
	archive.Storage.Kodo.Bucket, archive.Storage.Kodo.Region, archive.Storage.Kodo.Prefix, archive.Storage.Kodo.HashDomain = "example", "na0", "objects", "https://archive.example.invalid"
	archive.Server.Listen = "127.0.0.1:0"
	if err := archive.Validate(); err != nil {
		t.Fatalf("archive dynamic listen port: %v", err)
	}

	executor := DefaultExecutor()
	executor.Server.Listen = "127.0.0.1:0"
	if err := executor.Validate(); err != nil {
		t.Fatalf("executor dynamic listen port: %v", err)
	}

	web := DefaultWeb()
	web.Server.Listen = "127.0.0.1:0"
	web.Server.ContentListen = "localhost:0"
	web.Archive.URL = "http://127.0.0.1:0"
	if err := web.Validate(); err == nil || !strings.Contains(err.Error(), "archive.url port") {
		t.Fatalf("archive endpoint port zero: %v", err)
	}
	web.Archive.URL = "http://127.0.0.1:8092"
	if err := web.Validate(); err != nil {
		t.Fatalf("independent dynamic Web listen ports: %v", err)
	}
}

func writeConfig(t *testing.T, dir, name, data string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func loadArchiveError(path string) error  { _, err := LoadArchive(path); return err }
func loadWebError(path string) error      { _, err := LoadWeb(path); return err }
func loadExecutorError(path string) error { _, err := LoadExecutor(path); return err }

func TestExecutorNodeConfig(t *testing.T) {
	const valid = "executor: {id: node-01, rx_bytes_per_sec: 100, tx_bytes_per_sec: 200}\n"
	path := writeConfig(t, t.TempDir(), "node.yaml", valid)
	cfg, err := LoadExecutor(path)
	if err != nil || cfg.Executor == nil || cfg.Executor.ID != "node-01" || cfg.Executor.TxBytesPerSec != 200 {
		t.Fatal(cfg.Executor, err)
	}
	for _, bad := range []string{"executor: {}", strings.Replace(valid, "100", "1.5", 1), strings.Replace(valid, "200", "0", 1), strings.Replace(valid, "node-01", "bad id", 1)} {
		if _, err := LoadExecutor(writeConfig(t, t.TempDir(), "bad.yaml", bad)); err == nil {
			t.Fatal(bad)
		}
	}
}

func TestExecutorDeployedConcurrency(t *testing.T) {
	path := writeConfig(t, t.TempDir(), "executor.yaml", `
collection: {workers: 96, metadata_workers: 9, asset_workers: 64}
database: {max_open_conns: 177}
`)
	cfg, err := LoadExecutor(path)
	if err != nil {
		t.Fatal(err)
	}
	c := cfg.Collection
	if c.Workers != 96 || c.MetadataWorkers != 9 || c.AssetWorkers != 64 || cfg.Database.MaxOpenConns != 177 {
		t.Fatal(c, cfg.Database.MaxOpenConns)
	}
}

func TestExecutorConfiguredConcurrency(t *testing.T) {
	for _, tc := range []struct {
		name                                 string
		tasks, metadata, assets, connections int
		want                                 string
	}{
		{"all above 64", 128, 80, 96, 312, ""},
		{"one connection short", 96, 9, 64, 176, "at least 177"},
		{"zero tasks", 0, 9, 64, 177, "collection.workers"},
		{"negative metadata", 96, -1, 64, 177, "collection.metadata_workers"},
		{"zero assets", 96, 9, 0, 177, "collection.asset_workers"},
		{"connection count overflow", 96, 9, math.MaxInt, 177, "max_open_conns"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := DefaultExecutor()
			cfg.Collection.Workers = tc.tasks
			cfg.Collection.MetadataWorkers = tc.metadata
			cfg.Collection.AssetWorkers = tc.assets
			cfg.Database.MaxOpenConns = tc.connections
			err := cfg.Validate()
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want %q", err, tc.want)
			}
		})
	}
}

func TestAssetStageLimits(t *testing.T) {
	for _, key := range []string{"asset_check_workers", "asset_upload_workers"} {
		for _, v := range []string{"-1", "9", "1.5", "0", "3"} {
			cfg, err := LoadExecutor(writeConfig(t, t.TempDir(), "executor.yaml", "collection: {asset_workers: 8, "+key+": "+v+"}"))
			if v == "0" || v == "3" {
				if err != nil || v == "3" && cfg.Collection.AssetCheckWorkers+cfg.Collection.AssetUploadWorkers != 3 {
					t.Fatal(key, v, err)
				}
			} else if err == nil {
				t.Fatal(key, v)
			}
		}
	}
}

func TestAssetBufferBytes(t *testing.T) {
	for _, v := range []string{"-1", "67108863", "1.5", "0", "67108864", "4294967296"} {
		cfg, err := LoadExecutor(writeConfig(t, t.TempDir(), "executor.yaml", "collection: {asset_buffer_bytes: "+v+"}"))
		switch v {
		case "0", "67108864", "4294967296":
			if err != nil || fmt.Sprint(cfg.Collection.AssetBufferBytes) != v {
				t.Fatal(v, err)
			}
		default:
			if err == nil {
				t.Fatal(v)
			}
		}
	}
}

func TestDirectUploadLimits(t *testing.T) {
	for _, v := range []string{"-1", "67108865"} {
		_, err := LoadExecutor(writeConfig(t, t.TempDir(), "executor.yaml", "collection: {direct_upload_min_bytes: "+v+"}"))
		if err == nil || !strings.Contains(err.Error(), "direct_upload_min_bytes") {
			t.Fatal(v, err)
		}
	}
	_, err := LoadArchive(writeConfig(t, t.TempDir(), "archive.yaml", "storage: {driver: kodo, kodo: {verify_workers: -1}}"))
	if err == nil || !strings.Contains(err.Error(), "verify_workers") {
		t.Fatal(err)
	}
}
