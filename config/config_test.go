package config

import (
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
	wantArchive.Storage.Local.Dir = resolvePath("rescratch-archive.example.yaml", wantArchive.Storage.Local.Dir)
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
	sync, err := LoadSync("rescratch-sync.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(sync, DefaultSync()) {
		t.Fatal("sync example and defaults differ")
	}
}

func TestServiceOverridesAndRelativePaths(t *testing.T) {
	dir := t.TempDir()
	archivePath := writeConfig(t, dir, "archive.yaml", `database:
  host: db.example.test
  port: 5433
  ssl_mode: verify-full
  ssl_root_cert: /certs/ca.pem
  connect_timeout: 750ms
  max_open_conns: 3
  max_idle_conns: 0
  conn_max_lifetime: 0s
  conn_max_idle_time: 1m
storage:
  local:
    dir: objects
`)
	archive, err := LoadArchive(archivePath)
	if err != nil {
		t.Fatal(err)
	}
	if archive.Database.Host != "db.example.test" || archive.Database.Port != 5433 ||
		archive.Database.ConnectTimeout != 750*time.Millisecond || archive.Database.MaxIdleConns != 0 ||
		archive.Database.ConnMaxLifetime != 0 || archive.Database.ConnMaxIdleTime != time.Minute ||
		archive.Storage.Local.Dir != filepath.Join(dir, "objects") {
		t.Fatal("archive overrides or relative storage path were not preserved")
	}

	webPath := writeConfig(t, dir, "web.yaml", "fixture:\n  path: fixtures/projects.json\n")
	web, err := LoadWeb(webPath)
	if err != nil {
		t.Fatal(err)
	}
	if web.Fixture.Path != filepath.Join(dir, "fixtures/projects.json") {
		t.Fatalf("fixture path = %q", web.Fixture.Path)
	}

	syncPath := writeConfig(t, dir, "sync.yaml", `collection:
  workers: 4
  metadata_workers: 3
  asset_workers: 12
  requests_per_second: 1.5
  max_projects_per_run: 2000
  project_time_budget: 30m
`)
	sync, err := LoadSync(syncPath)
	if err != nil {
		t.Fatal(err)
	}
	if sync.Collection.Workers != 4 || sync.Collection.RequestsPerSecond != 1.5 ||
		sync.Collection.MaxProjectsPerRun != 2000 || sync.Collection.ProjectTimeBudget != 30*time.Minute {
		t.Fatal("sync collection overrides were not preserved")
	}
}

func TestServiceSchemasAreStrict(t *testing.T) {
	tests := []struct {
		name, input, want string
		load              func(string) error
	}{
		{"archive rejects Web", "web: {}", "invalid YAML", loadArchiveError},
		{"web rejects storage", "storage: {driver: local}", "invalid YAML", loadWebError},
		{"sync rejects archive auth", "auth: {publisher_token_env: SECRET}", "invalid YAML", loadSyncError},
		{"empty", "", "must not be empty", loadWebError},
		{"null document", "null", "must be a mapping", loadWebError},
		{"unknown field", "database: {porrt: 5432}", "invalid YAML", loadWebError},
		{"duplicate key", "database: {port: 5432, port: 5433}", "invalid YAML", loadWebError},
		{"multiple documents", "database: {}\n---\ndatabase: {}\n", "exactly one", loadWebError},
		{"null section", "database: null", "database must not be null", loadWebError},
		{"inline password", "database: {password: secret-inline}", "invalid YAML", loadWebError},
		{"fractional port", "database: {port: 5432.5}", "must be an integer", loadWebError},
		{"fractional workers", "collection: {workers: 1.5}", "must be an integer", loadSyncError},
		{"public archive bind", "server: {listen: '0.0.0.0:8092'}", "loopback", loadArchiveError},
		{"plain Sync archive", "archive: {url: 'http://127.0.0.1:8092'}", "HTTPS", loadSyncError},
		{"bad rate", "collection: {requests_per_second: 0}", "finite and positive", loadSyncError},
		{"cross-service token", "auth: {reader_token_env: ''}", "must not be empty", loadSyncError},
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
		{"non-local HTTP archive", "http://archive.example", "127.0.0.1:8080", "", "archive.url"},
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
	archive.Server.Listen = "127.0.0.1:0"
	if err := archive.Validate(); err != nil {
		t.Fatalf("archive dynamic listen port: %v", err)
	}

	sync := DefaultSync()
	sync.Server.Listen = "127.0.0.1:0"
	if err := sync.Validate(); err != nil {
		t.Fatalf("sync dynamic listen port: %v", err)
	}

	web := DefaultWeb()
	web.Archive.URL = "http://127.0.0.1:0"
	if err := web.Validate(); err == nil || !strings.Contains(err.Error(), "archive.url port") {
		t.Fatalf("archive endpoint port zero: %v", err)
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

func loadArchiveError(path string) error { _, err := LoadArchive(path); return err }
func loadWebError(path string) error     { _, err := LoadWeb(path); return err }
func loadSyncError(path string) error    { _, err := LoadSync(path); return err }
