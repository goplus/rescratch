package main

import (
	"bytes"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestBackfillCommand(t *testing.T) {
	db := testpostgres.NewThrough(t, "../../migrations", "015_collection_results_cursor.sql")
	var name string
	if err := db.QueryRow("SELECT current_database()").Scan(&name); err != nil {
		t.Fatal(err)
	}
	dsn, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	dsn.Path = "/" + name
	query := dsn.Query()
	query.Del("dbname")
	dsn.RawQuery = query.Encode()
	t.Setenv("DATABASE_URL", dsn.String())
	dir := t.TempDir()
	for _, dry := range []string{"true", "false"} {
		var out bytes.Buffer
		err := run(t.Context(), []string{"--dry-run=" + dry, "--storage-dir", dir}, &out)
		want := "dry_run=" + dry + " new_commits=0 new_mappings=0 lost=0 bad_hash=0\n"
		if err != nil || out.String() != want {
			t.Fatalf("output %q, error %v", out.String(), err)
		}
	}
	file := filepath.Join(dir, "file")
	if err = os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{nil, {"--no-such-flag"}, {"--storage-dir", file}, {"--storage-dir", filepath.Join(dir, "absent")}, {"--storage-dir", dir, "--storage-kodo-region", "z0"}, {"--storage-kodo-bucket", "b", "--storage-dir", dir}} {
		if err := run(t.Context(), args, &bytes.Buffer{}); err == nil {
			t.Fatalf("accepted invalid options %q", args)
		}
	}
	t.Setenv("DATABASE_URL", "")
	if err := run(t.Context(), []string{"--storage-dir", dir}, &bytes.Buffer{}); err == nil {
		t.Fatal("missing database connection accepted")
	}
}
