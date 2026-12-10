// Package testpostgres 为集成测试创建独立数据库并应用迁移。
package testpostgres

import (
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/config"
	_ "github.com/lib/pq"
)

func New(t *testing.T, migrationDir string) *sql.DB {
	t.Helper()
	return NewThrough(t, migrationDir, "")
}

// NewThrough creates an isolated database at the named migration for upgrade tests.
func NewThrough(t *testing.T, migrationDir, last string) *sql.DB {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a disposable PostgreSQL cluster with CREATEDB permission")
	}
	base, err := url.Parse(dsn)
	if err != nil || (base.Scheme != "postgres" && base.Scheme != "postgresql") {
		t.Fatal("TEST_DATABASE_URL must be a PostgreSQL URL")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("invalid test database configuration")
	}
	t.Cleanup(func() { _ = admin.Close() })
	name := "rescratch_storage_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.ExecContext(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatal("could not create isolated storage test database")
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP DATABASE " + name); err != nil {
			t.Errorf("drop storage test database: %v", err)
		}
	})
	base.Path = "/" + name
	params := base.Query()
	params.Del("dbname")
	base.RawQuery = params.Encode()
	db, err := sql.Open("postgres", base.String())
	if err != nil {
		t.Fatal("invalid isolated database configuration")
	}
	t.Cleanup(func() { _ = db.Close() })
	migrations, err := filepath.Glob(filepath.Join(migrationDir, "*.sql"))
	if err != nil || len(migrations) == 0 {
		t.Fatalf("find PostgreSQL migrations: %v", err)
	}
	found := last == ""
	for _, path := range migrations {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(t.Context(), string(raw)); err != nil {
			t.Fatalf("apply %s: %v", path, err)
		}
		if filepath.Base(path) == last {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("migration not found: %s", last)
	}
	return db
}

// DatabaseConfig points a server process at the same isolated database as db.
func DatabaseConfig(t *testing.T, db *sql.DB) config.Database {
	t.Helper()
	u, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultWeb().Database
	cfg.Host = u.Hostname()
	if port := u.Port(); port != "" {
		cfg.Port, err = strconv.Atoi(port)
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg.User = u.User.Username()
	if mode := u.Query().Get("sslmode"); mode != "" {
		cfg.SSLMode = mode
	}
	cfg.SSLRootCert = u.Query().Get("sslrootcert")
	cfg.PasswordEnv = "RESCRATCH_SERVER_TEST_PASSWORD"
	password, _ := u.User.Password()
	t.Setenv(cfg.PasswordEnv, password)
	if err := db.QueryRow("SELECT current_database()").Scan(&cfg.Name); err != nil {
		t.Fatal(err)
	}
	return cfg
}
