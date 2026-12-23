package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestDiscoveryCLIRequiresConfig(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), nil, &out); err == nil {
		t.Fatal("accepted missing config")
	}
}

func TestDiscoveryCLIRequiresSchedulerConfig(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	cfg := testpostgres.DatabaseConfig(t, db)
	path := filepath.Join(t.TempDir(), "discovery.yaml")
	content := fmt.Sprintf("database:\n  host: %s\n  port: %d\n  name: %s\n  user: %s\n  password_env: %s\n  ssl_mode: %s\ndiscovery: {enabled: true, start_id: 1, end_id: 3, batch_size: 2, track_task_types: [scratch.project.metadata.v1]}\n", cfg.Host, cfg.Port, cfg.Name, cfg.User, cfg.PasswordEnv, cfg.SSLMode)
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"-config", path, "-once"}, &bytes.Buffer{}); err == nil {
		t.Fatal("accepted missing scheduler config")
	}
}
