package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/goplus/rescratch/config"
	"github.com/goplus/rescratch/internal/testpostgres"
	"gopkg.in/yaml.v3"
)

func TestArchiveStartup(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	cfg := config.Default()
	cfg.Database = testpostgres.DatabaseConfig(t, db)
	cfg.Archive.Listen = "127.0.0.1:0"
	cfg.Blob.Dir = t.TempDir()
	path := filepath.Join(t.TempDir(), "archive.yaml")
	data, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RESCRATCH_CONFIG", path)
	t.Setenv(cfg.Archive.PublisherTokenEnv, "test-publisher")
	t.Setenv(cfg.Archive.ReaderTokenEnv, "test-reader")
	t.Setenv(cfg.Archive.ImporterTokenEnv, "")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, nil); err != nil {
		t.Fatal(err)
	}
	t.Setenv(cfg.Archive.ReaderTokenEnv, "test-publisher")
	if err := run(ctx, nil); err == nil || !strings.Contains(err.Error(), "tokens must differ") {
		t.Fatalf("equal credentials: %v", err)
	}
}
