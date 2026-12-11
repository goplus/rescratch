package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestExampleConfig(t *testing.T) {
	cfg, err := Load("rescratch.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cfg, Default()) {
		t.Fatal("example configuration and defaults differ")
	}
}

func TestLoadOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rescratch.yaml")
	if err := os.WriteFile(path, []byte(`database:
  host: db.example.test
  port: 5433
  ssl_mode: verify-full
  ssl_root_cert: /certs/ca.pem
  connect_timeout: 750ms
  max_open_conns: 3
  max_idle_conns: 0
  conn_max_lifetime: 0s
  conn_max_idle_time: 1m
`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	db := cfg.Database
	if db.Host != "db.example.test" || db.Port != 5433 || db.Name != "rescratch" ||
		db.ConnectTimeout != 750*time.Millisecond || db.MaxIdleConns != 0 ||
		db.ConnMaxLifetime != 0 || db.ConnMaxIdleTime != time.Minute || db.SSLMode != "verify-full" {
		t.Fatal("overrides, duration units, zero values or defaults were not preserved")
	}
	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml")); err == nil {
		t.Fatal("missing configuration file must fail")
	}
}

func TestLoadRejectsInvalidConfig(t *testing.T) {
	for name, input := range map[string]string{
		"same listeners":       "web: {listen: '127.0.0.1:8092'}",
		"content without port": "web: {content_listen: 'localhost'}",
		"invalid content port": "web: {content_listen: 'localhost:65536'}",
		"content on web":       "web: {content_listen: '127.0.0.1:8080'}",
		"content on archive":   "web: {content_listen: '127.0.0.1:8092'}",
		"empty bucket":         "blob: {driver: kodo}",
		"invalid driver":       "blob: {driver: other}",
		"empty token env":      "archive: {reader_token_env: ''}",
		"empty document":       "",
		"null document":        "null",
		"unknown section":      "databse: {}",
		"unknown field":        "database: {porrt: 5432}",
		"duplicate key":        "database: {port: 5432, port: 5433}",
		"null database":        "database: null",
		"scalar database":      "database: secret-scalar",
		"inline password":      "database: {password: secret-inline}",
		"invalid port type":    "database: {port: secret-value}",
		"omitted TLS value":    "database:\n  host: db.example.test\n  ssl_mode:\n",
		"null host":            "database: {host: null}",
		"null timeout":         "database: {connect_timeout: ~}",
		"fractional port":      "database: {port: 65535.99}",
		"fractional open":      "database: {max_open_conns: 10.5}",
		"fractional idle":      "database: {max_idle_conns: -0.5}",
		"multiple documents":   "database: {}\n---\ndatabase: {}\n",
		"blank host":           "database: {host: ' '}",
		"blank name":           "database: {name: ''}",
		"blank user":           "database: {user: ''}",
		"blank password env":   "database: {password_env: ''}",
		"port zero":            "database: {port: 0}",
		"port too high":        "database: {port: 65536}",
		"unknown TLS mode":     "database: {ssl_mode: secret-mode}",
		"TLS missing CA":       "database: {ssl_mode: verify-full}",
		"timeout zero":         "database: {connect_timeout: 0s}",
		"bad duration":         "database: {connect_timeout: secret-duration}",
		"unlimited open conns": "database: {max_open_conns: 0}",
		"too many idle conns":  "database: {max_open_conns: 1, max_idle_conns: 2}",
		"negative idle conns":  "database: {max_idle_conns: -1}",
		"negative lifetime":    "database: {conn_max_lifetime: -1s}",
		"negative idle time":   "database: {conn_max_idle_time: -1s}",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(input), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := Load(path)
			if err == nil {
				t.Fatal("invalid configuration was accepted")
			}
			if strings.Contains(err.Error(), "secret-") {
				t.Fatal("error exposed a configuration value")
			}
		})
	}
}

func TestPasswordEnvironment(t *testing.T) {
	db := Default().Database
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
	t.Setenv(db.PasswordEnv, "")
	if err := os.Unsetenv(db.PasswordEnv); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Password(); err == nil {
		t.Fatal("missing password environment variable must fail")
	}
}

func TestArchiveURL(t *testing.T) {
	for _, tc := range []struct {
		url   string
		valid bool
	}{
		{"https://[", false}, {"127.0.0.1:8092", false}, {"https:///archive", false}, {"ftp://archive.example", false},
		{"http://localhost:8080", false}, {"http://LOCALHOST:8092", true}, {"http://127.0.0.1:8092", true}, {"http://archive.example", true}, {"http://10.0.0.10:8092", true}, {"https://archive.example", true},
	} {
		t.Run(tc.url, func(t *testing.T) {
			cfg := Default()
			cfg.Web.ArchiveURL = tc.url
			err := cfg.Validate()
			if (err == nil) != tc.valid || err != nil && !strings.Contains(err.Error(), "web.archive_url") {
				t.Fatalf("Validate returned %v", err)
			}
		})
	}
}

func TestListenerValidation(t *testing.T) {
	for _, tc := range []struct{ web, content, diagnostic string }{
		{"localhost:8092", "", "archive.listen and web.listen"},
		{"[::]:8080", "127.0.0.1:8080", "overlaps"},
		{"127.0.0.1:8080", ":8092", "overlaps"},
		{"LOCALHOST:8080", "[::1]:08080", "overlaps"},
		{"[::1]:8080", "localhost:8080", "overlaps"},
		{"[::1]:8080", "[0:0:0:0:0:0:0:1]:8080", "overlaps"},
		{"127.0.0.1:8080", "localhost", "missing port"},
		{"127.0.0.1:8080", "localhost:65536", "expected 1 through 65535"},
		{"127.0.0.1:8080", "localhost:0", "expected 1 through 65535"},
		{"127.0.0.1:8080", "0.0.0.0:8182", ""},
		{"127.0.0.1:8080", "127.0.0.2:8080", ""},
	} {
		t.Run(tc.web+"/"+tc.content, func(t *testing.T) {
			cfg := Default()
			cfg.Web.Listen, cfg.Web.ContentListen = tc.web, tc.content
			err := cfg.Validate()
			if tc.diagnostic == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.diagnostic) || !strings.Contains(err.Error(), tc.content) {
				t.Fatalf("Validate returned %v", err)
			}
		})
	}
}
