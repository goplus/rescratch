package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/lib/pq"
	"gopkg.in/yaml.v3"
)

func TestOpenReaderModes(t *testing.T) {
	cfg := config.DefaultWeb()
	cfg.Fixture.Path = "../../testdata/web/projects.json"
	reader, closeReader, err := openReader(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeReader()
	if err := reader.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := config.LoadWeb("not-found.yaml"); err == nil {
		t.Fatal("missing database configuration must fail, not fall back to fixtures")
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
			cfg, err := config.LoadWeb(path)
			if err == nil {
				_, _, err = openReader(context.Background(), cfg)
			}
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
	auth, err := administratorAuthorizer("RESCRATCH_ADMIN_TOKEN")
	if err != nil || auth != nil {
		t.Fatal("absent token must leave administration unauthenticated")
	}
	t.Setenv("RESCRATCH_ADMIN_TOKEN", "")
	if _, err := administratorAuthorizer("RESCRATCH_ADMIN_TOKEN"); err == nil {
		t.Fatal("explicit empty token must fail startup")
	}
	t.Setenv("RESCRATCH_ADMIN_TOKEN", "short")
	if _, err := administratorAuthorizer("RESCRATCH_ADMIN_TOKEN"); err == nil {
		t.Fatal("short administrator token must fail startup")
	}
	t.Setenv("RESCRATCH_ADMIN_TOKEN", "temporary-admin-token")
	auth, err = administratorAuthorizer("RESCRATCH_ADMIN_TOKEN")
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

func TestWebStartup(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	cfg := config.DefaultWeb()
	cfg.Database = testpostgres.DatabaseConfig(t, db)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Server.Listen = listener.Addr().String()
	listener.Close()
	path := filepath.Join(t.TempDir(), "web.yaml")
	save := func() {
		t.Helper()
		raw, err := yaml.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	save()
	t.Setenv("RESCRATCH_CONFIG", path)
	t.Setenv(cfg.Archive.ReaderTokenEnv, "test-reader")
	t.Setenv("RESCRATCH_EXECUTOR_READ_TOKEN", "test-sync-reader-token")
	ctx := t.Context()
	startAndCheck := func(afterReady func()) {
		t.Helper()
		ctx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		done := make(chan error, 1)
		go func() { done <- run(ctx, nil) }()
		for {
			select {
			case err := <-done:
				t.Fatalf("Web exited before ready: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
			resp, err := http.Get("http://" + cfg.Server.Listen + "/health/ready")
			if err != nil {
				continue
			}
			resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatalf("readiness: %d", resp.StatusCode)
			}
			if afterReady != nil {
				afterReady()
			}
			stop()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	if err := run(ctx, nil); err == nil || !strings.Contains(err.Error(), "read-only database user") {
		t.Fatalf("writer account: %v", err)
	}
	var canCreate bool
	if err := db.QueryRow("SELECT rolsuper OR rolcreaterole FROM pg_roles WHERE rolname=current_user").Scan(&canCreate); err != nil {
		t.Fatal(err)
	}
	if !canCreate {
		t.Skip("creating a Web reader requires CREATEROLE")
	}
	role := "web_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	password := uuid.NewString()
	if _, err := db.Exec("CREATE ROLE " + role + " LOGIN PASSWORD " + pq.QuoteLiteral(password)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := db.Exec("DROP OWNED BY " + role + "; DROP ROLE " + role); err != nil {
			t.Error(err)
		}
	})
	if _, err := db.Exec("GRANT USAGE ON SCHEMA mirror, archive TO " + role + "; GRANT SELECT ON ALL TABLES IN SCHEMA mirror, archive TO " + role); err != nil {
		t.Fatal(err)
	}
	cfg.Database.User = role
	t.Setenv(cfg.Database.PasswordEnv, password)
	save()
	const publicationTable = "mirror.catalog_publication_operations"
	revokeArchiveRead := "REVOKE SELECT ON " + publicationTable + " FROM " + role
	grantArchiveRead := "GRANT SELECT (project_id, receipt_json, published_at, observation_id, source_run_id) ON " + publicationTable + " TO " + role
	if _, err := db.Exec(revokeArchiveRead); err != nil {
		t.Fatal(err)
	}
	limited, cancel := context.WithTimeout(ctx, 2*time.Second)
	err = run(limited, nil)
	cancel()
	if err == nil || !strings.Contains(err.Error(), "check archive events") {
		t.Fatalf("missing archive events grant: %v", err)
	}
	if _, err := db.Exec(grantArchiveRead); err != nil {
		t.Fatal(err)
	}
	startAndCheck(func() {
		if _, err := db.Exec("REVOKE SELECT (receipt_json) ON " + publicationTable + " FROM " + role); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := db.Exec(grantArchiveRead); err != nil {
				t.Error(err)
			}
		}()
		resp, err := http.Get("http://" + cfg.Server.Listen + "/api/v1/archive-events?kind=first_archive")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body api.APIErrorResponse
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusServiceUnavailable || body.Code != "SERVICE_UNAVAILABLE" {
			t.Fatalf("archive events after revoking grant: %d %+v", resp.StatusCode, body)
		}
	})
	t.Run("publisher alone cannot start web", func(t *testing.T) {
		t.Setenv(cfg.Archive.ReaderTokenEnv, "")
		t.Setenv("RESCRATCH_STORAGE_TOKEN", "test-publisher")
		limited, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := run(limited, nil); err == nil || !strings.Contains(err.Error(), "archive reader token is required") {
			t.Fatalf("missing reader: %v", err)
		}
	})
	if _, err := db.Exec("GRANT SELECT(run_id) ON sync.collection_runs TO " + role); err != nil {
		t.Fatal(err)
	}
	limited, cancel = context.WithTimeout(ctx, 2*time.Second)
	err = run(limited, nil)
	cancel()
	if err == nil || !strings.Contains(err.Error(), "read access to sync") {
		t.Fatalf("sync reader: %v", err)
	}
	if _, err := db.Exec("REVOKE SELECT(run_id) ON sync.collection_runs FROM " + role); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("GRANT INSERT(project_id) ON mirror.projects TO " + role); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, nil); err == nil || !strings.Contains(err.Error(), "write privileges") {
		t.Fatalf("partial writer: %v", err)
	}
	cfg.Fixture.Path, err = filepath.Abs("../../testdata/web/projects.json")
	if err != nil {
		t.Fatal(err)
	}
	save()
	startAndCheck(nil)
}

func TestContentListenerLifecycle(t *testing.T) {
	reserve := func() net.Listener {
		t.Helper()
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	business, content := reserve(), reserve()
	cfg := config.DefaultWeb()
	var err error
	cfg.Fixture.Path, err = filepath.Abs("../../testdata/web/projects.json")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Server.Listen = business.Addr().String()
	cfg.Server.ContentListen = content.Addr().String()
	raw, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "web.yaml")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	business.Close()
	defer content.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := run(ctx, []string{"-config", path}); err == nil || !strings.Contains(err.Error(), "content HTTP listener failed on "+cfg.Server.ContentListen) {
		t.Fatalf("occupied content address: %v", err)
	}
	content.Close()
	done := make(chan error, 1)
	go func() { done <- run(ctx, []string{"-config", path}) }()
	for _, probe := range []struct {
		addr, path string
		want       int
	}{
		{cfg.Server.Listen, "/health/ready", http.StatusOK},
		{cfg.Server.ContentListen, "/health/ready", http.StatusNotFound},
		{cfg.Server.ContentListen, "/api/v1/projects/100/thumbnail", http.StatusServiceUnavailable}, // Fixture has no file reader.
	} {
		for {
			resp, err := http.Get("http://" + probe.addr + probe.path)
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode != probe.want {
					t.Fatalf("%s%s: got %d, want %d", probe.addr, probe.path, resp.StatusCode, probe.want)
				}
				break
			}
			select {
			case err := <-done:
				t.Fatalf("Web exited before request succeeded: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
