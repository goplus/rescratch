package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestDiscoveryCLIRequiresExplicitFixture(t *testing.T) {
	var out bytes.Buffer
	for _, args := range [][]string{nil, {"-config", "missing.yaml"}, {"-config", "missing.yaml", "extra"}} {
		if err := run(t.Context(), args, &out); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}
func TestDiscoveryCLIRestart(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	cfg := testpostgres.DatabaseConfig(t, db)
	path := filepath.Join(t.TempDir(), "discovery.yaml")
	content := fmt.Sprintf("database:\n  host: %s\n  port: %d\n  name: %s\n  user: %s\n  password_env: %s\n  ssl_mode: %s\ndiscovery: {enabled: true, start_id: 1, end_id: 3, batch_size: 2, track_task_types: [scratch.project.metadata.v1]}\n", cfg.Host, cfg.Port, cfg.Name, cfg.User, cfg.PasswordEnv, cfg.SSLMode)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	for range 4 {
		if err := run(t.Context(), []string{"-config", path, "-fixture", "-once"}, &out); err != nil {
			t.Fatal(err)
		}
	}
	var submissions, targets, processed int
	err := db.QueryRow(`SELECT (SELECT count(*) FROM discovery.submissions),(SELECT count(*) FROM discovery.targets),(SELECT count(*) FROM discovery.inbox WHERE processed_at IS NOT NULL)`).Scan(&submissions, &targets, &processed)
	if err != nil || submissions != 2 || targets != 3 || processed != 2 {
		t.Fatalf("restart %d/%d/%d: %v", submissions, targets, processed, err)
	}
	if _, err = db.Exec("UPDATE discovery.targets SET next_check_at=now() WHERE project_id=1"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = run(t.Context(), []string{"-config", path, "-fixture", "-once"}, &out); err != nil {
			t.Fatal(err)
		}
	}
	var refreshed int
	if err = db.QueryRow(`SELECT count(*) FROM discovery.submissions s JOIN discovery.targets t USING(target_id)
 WHERE s.spec->>'group'='scratch-refresh' AND s.applied_at IS NOT NULL AND t.next_check_at>t.last_success_at`).Scan(&refreshed); err != nil || refreshed != 1 {
		t.Fatal(refreshed, err)
	}
	if !strings.Contains(out.String(), "no Scratch requests or Archive writes") {
		t.Fatal("fixture disclosure missing")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err = run(ctx, []string{"-config", path, "-fixture"}, io.Discard); err != nil {
		t.Fatal(err)
	}
}
