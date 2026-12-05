package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/goplus/rescratch/config"
)

func TestStorageConfigValidatedBeforeDatabase(t *testing.T) {
	for _, tc := range []struct {
		name, token, repositories, want string
		flags                           []string
	}{
		{"missing token", "", "demo", "RESCRATCH_STORAGE_TOKEN must be set", nil},
		{"no repository list", "test-token", "", "configuration could not be loaded", nil},
		{"invalid repository", "test-token", "demo, bad/id", `invalid repository ID "bad/id"`, nil},
		{"empty item", "test-token", "demo, ", `invalid repository ID ""`, nil},
		{"spaces trimmed", "test-token", "demo, import-demo", "configuration could not be loaded", nil},
		{"two backends", "test-token", "demo", "choose either local Storage or Kodo", []string{"-storage-kodo-bucket", "test-bucket"}},
		{"region without bucket", "test-token", "demo", "Kodo region and prefix require -storage-kodo-bucket", []string{"-storage-kodo-region", "na0"}},
		{"public listener", "test-token", "demo", "Storage requires PostgreSQL mode and a loopback listen address", []string{"-listen", "0.0.0.0:8080"}},
		{"fixture mode", "test-token", "demo", "Storage requires PostgreSQL mode and a loopback listen address", []string{"-fixture", "projects.json"}},
		{"archive-only requires storage", "test-token", "", "archive-only requires a storage backend", []string{"-archive-only", "-storage-dir="}},
		{"archive-only with Sync reports", "test-token", "", "-archive-only cannot be combined with -sync-url", []string{"-archive-only", "-sync-url", "http://127.0.0.1:8091"}},
		{"Sync read token required", "test-token", "", "invalid Sync read token configuration: RESCRATCH_SYNC_READ_TOKEN", []string{"-sync-url", "http://127.0.0.1:8091"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			originalFlags, originalArgs := flag.CommandLine, os.Args
			t.Cleanup(func() { flag.CommandLine, os.Args = originalFlags, originalArgs })
			flag.CommandLine = flag.NewFlagSet("rescratch-server", flag.ContinueOnError)
			flag.CommandLine.SetOutput(io.Discard)
			os.Args = []string{"rescratch-server", "-config", filepath.Join(t.TempDir(), "missing.yaml"), "-storage-dir", t.TempDir()}
			if tc.repositories != "" {
				os.Args = append(os.Args, "-storage-repos", tc.repositories)
			}
			os.Args = append(os.Args, tc.flags...)
			t.Setenv("RESCRATCH_STORAGE_TOKEN", tc.token)
			t.Setenv("RESCRATCH_SYNC_READ_TOKEN", "")
			if err := run(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected startup error %q, got %v", tc.want, err)
			}
		})
	}
}

func TestDatabaseURL(t *testing.T) {
	db := config.Default().Database
	db.Host = "::1"
	db.Name = "test db"
	db.User = "user@name"
	db.SSLMode = "verify-full"
	db.SSLRootCert = "/certs/root cert.pem"
	db.ConnectTimeout = 750 * time.Millisecond
	password := "special:@/?#% password"
	u, err := url.Parse(databaseURL(db, password, true))
	if err != nil {
		t.Fatal(err)
	}
	actual, _ := u.User.Password()
	if actual != password || u.User.Username() != db.User || u.Host != "[::1]:5432" || u.Path != "/test db" {
		t.Fatal("credentials or database address were not escaped correctly")
	}
	if u.Query().Get("connect_timeout") != "1" || u.Query().Get("sslmode") != "verify-full" || u.Query().Get("sslrootcert") != db.SSLRootCert || !strings.Contains(u.Query().Get("options"), "default_transaction_read_only=on") {
		t.Fatal("TLS, timeout or read-only settings missing")
	}
	writable, err := url.Parse(databaseURL(db, password, false))
	if err != nil {
		t.Fatal(err)
	}
	if writable.Query().Get("options") != "-c timezone=UTC" {
		t.Fatal("Storage database URL must retain UTC and allow writes")
	}
}

func TestOpenReaderModes(t *testing.T) {
	reader, closeReader, err := openReader(context.Background(), "not-used.yaml", "../../testdata/web/projects.json")
	if err != nil {
		t.Fatal(err)
	}
	defer closeReader()
	if err := reader.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, _, err := openReader(context.Background(), "not-found.yaml", ""); err == nil {
		t.Fatal("missing database configuration must fail, not fall back to fixtures")
	} else if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing configuration cause was lost: %v", err)
	}
}

func TestOpenReaderConfigurationDiagnostics(t *testing.T) {
	const password = "startup-secret"
	t.Setenv("RESCRATCH_STARTUP_TEST_PASSWORD", password)
	for _, tc := range []struct {
		name   string
		config string
		want   string
	}{
		{
			name:   "invalid field",
			config: "database:\n  port: 0\n",
			want:   "database.port must be between 1 and 65535",
		},
		{
			name:   "invalid URL",
			config: "database:\n  host: bad host\n  password_env: RESCRATCH_STARTUP_TEST_PASSWORD\n",
			want:   "invalid URL escape",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(tc.config), 0600); err != nil {
				t.Fatal(err)
			}
			_, _, err := openReader(context.Background(), path, "")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected diagnostic %q, got %v", tc.want, err)
			}
			if strings.Contains(err.Error(), password) || strings.Contains(err.Error(), "postgres://") {
				t.Fatal("startup error exposed database credentials or connection URL")
			}
		})
	}
}

func TestAdministratorTokenEnvironment(t *testing.T) {
	t.Setenv("RESCRATCH_ADMIN_TOKEN", "test-token")
	if err := os.Unsetenv("RESCRATCH_ADMIN_TOKEN"); err != nil {
		t.Fatal(err)
	}
	auth, err := administratorAuthorizer()
	if err != nil || auth != nil {
		t.Fatal("absent token must leave administration unauthenticated")
	}
	t.Setenv("RESCRATCH_ADMIN_TOKEN", "")
	if _, err := administratorAuthorizer(); err == nil {
		t.Fatal("explicit empty token must fail startup")
	}
	t.Setenv("RESCRATCH_ADMIN_TOKEN", "short")
	if _, err := administratorAuthorizer(); err == nil {
		t.Fatal("short administrator token must fail startup")
	}
	t.Setenv("RESCRATCH_ADMIN_TOKEN", "temporary-admin-token")
	auth, err = administratorAuthorizer()
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := auth.Authorize(context.Background(), "temporary-admin-token"); err != nil || !ok {
		t.Fatal("configured token not accepted")
	}
	if _, err := auth.Authorize(context.Background(), "other-token"); err == nil {
		t.Fatal("wrong token accepted")
	}
}
