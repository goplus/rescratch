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
	cfg := config.DefaultArchive()
	cfg.Database = testpostgres.DatabaseConfig(t, db)
	cfg.Server.Listen = "127.0.0.1:0"
	cfg.Storage.Driver = "local"
	path := filepath.Join(t.TempDir(), "archive.yaml")
	data, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RESCRATCH_CONFIG", path)
	t.Setenv(cfg.Auth.PublisherTokenEnv, "test-publisher")
	t.Setenv(cfg.Auth.ReaderTokenEnv, "test-reader")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, nil); err == nil || !strings.Contains(err.Error(), "requires Kodo") {
		t.Fatalf("expected Kodo configuration error, got %v", err)
	}
	cfg.Storage.Driver = "kodo"
	k := &cfg.Storage.Kodo
	k.Bucket, k.Region, k.Prefix, k.OriginDomain = "bucket", "na0", "test", "https://hash.example.org"
	t.Setenv(k.AccessKeyEnv, "test-access")
	t.Setenv(k.SecretKeyEnv, "test-secret")
	data, err = yaml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err = run(ctx, nil); err != nil {
		t.Fatal(err)
	}
	t.Setenv(cfg.Auth.ReaderTokenEnv, "test-publisher")
	if err := run(ctx, nil); err == nil || !strings.Contains(err.Error(), "tokens must differ") {
		t.Fatalf("equal credentials: %v", err)
	}
}

func TestArchiveBackfill(t *testing.T) {
	db := testpostgres.New(t, "../../migrations")
	cfg := config.DefaultArchive()
	cfg.Database = testpostgres.DatabaseConfig(t, db)
	cfg.Storage.Driver = "kodo"
	k := &cfg.Storage.Kodo
	k.Bucket, k.Region, k.Prefix, k.OriginDomain = "bucket", "na0", "test", "https://hash.example.org"
	t.Setenv(k.AccessKeyEnv, "test-access")
	t.Setenv(k.SecretKeyEnv, "test-secret")
	path := filepath.Join(t.TempDir(), "archive.yaml")
	data, err := yaml.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if err = run(t.Context(), []string{"backfill", "-config", path}); err != nil {
		t.Fatal(err)
	}
	if err = run(t.Context(), []string{"backfill", "-after", "-1"}); err == nil {
		t.Fatal("negative cursor accepted")
	}
}
